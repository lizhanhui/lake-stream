//! Multi-host Distributed Broker KV Cluster Server, Bootstrapper, and Benchmark Driver.
//!
//! Designed to deploy and profile a real multi-host partition cluster (e.g., 3 hosts:
//! `tx1`, `tx2`, `tx3`) running `stream-manager`, `extent-node`, and `partition-manager`:
//!
//! - `bootstrap`: registers PS hosts, bootstraps `N` ordered ranges on PM, and assigns them.
//! - `server`: runs a `PartitionServer` host (claims pending ranges, opens SlateDB + `LakeWal`,
//!   renews serving grants against PM, serves FlatBuffers+HMAC TCP RPCs, and prints per-shard
//!   telemetry on shutdown).
//! - `bench`: connects a routed `PartitionClient` to PM and benchmarks point `put`/`get`/`cas`,
//!   cross-host `multi_get`, distributed `scan`, concurrent multi-worker scaling, and payload
//!   size sweeps (or a sustained `--duration-secs` load for `perf` CPU profiling).

use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::{Duration, Instant};

use bytes::Bytes;
use clap::{Parser, Subcommand};
use client::ClusterClient;
use hdrhistogram::Histogram;
use partition_client::{
    Key, Managers, PageLimit, PartitionClient, PartitionId, PartitionKey, Query, RangePartition,
    Scan, TableId,
    control::{
        Change, Command, Directory, PartitionSpec, PmControlRequest, PmReply, PmRequest, Server,
    },
    fb_codec::pm as pm_codec,
    rpc::Auth,
};
use partition_server::{GRANT, HostConfig, PartitionServer, WalStorageClass};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use uuid::Uuid;

#[cfg(not(target_env = "msvc"))]
use tikv_jemallocator::Jemalloc;

#[cfg(not(target_env = "msvc"))]
#[global_allocator]
static GLOBAL: Jemalloc = Jemalloc;

const TABLE: TableId = TableId(1);
const NS: u16 = 1;

#[derive(Parser)]
#[command(name = "kv_cluster_bench")]
struct Cli {
    /// PM cluster name (must match partition-manager.toml).
    #[arg(long, default_value = "kv-bench-3node")]
    cluster: String,
    /// Environment variable containing the shared >=32-byte PS HMAC key.
    #[arg(long, default_value = "LAKE_PS_RPC_KEY")]
    rpc_key_env: String,
    #[command(subcommand)]
    cmd: Cmd,
}

#[derive(Subcommand)]
enum Cmd {
    /// Bootstrap ranges, register PS servers, and assign ranges round-robin on PM.
    Bootstrap {
        #[arg(long)]
        pm: String,
        #[arg(long, default_value_t = 6)]
        ranges: usize,
        /// Object store URL prefix per range; `{id}` is replaced by partition ID (e.g. `s3://bucket/run1/range-{id}` or `file:///data/kv-bench/range-{id}`).
        #[arg(long)]
        binding_template: String,
        /// Comma-separated `id=incarnation=host:port` entries.
        #[arg(long)]
        servers: String,
    },
    /// Run a PartitionServer host on one machine.
    Server {
        /// Comma-separated PM endpoints (`host:port,...`).
        #[arg(long)]
        pm: String,
        /// Comma-separated StreamManager endpoints (`host:port,...`).
        #[arg(long)]
        sm: String,
        #[arg(long)]
        server_id: u64,
        #[arg(long)]
        incarnation: Uuid,
        #[arg(long)]
        listen: String,
        #[arg(long)]
        advertise: String,
        /// Comma-separated initial partition IDs to host (`1,4`).
        #[arg(long)]
        partitions: String,
        #[arg(long, default_value_t = 3)]
        rf: u8,
        #[arg(long, default_value = "journal_s3")]
        storage_class: String,
        #[arg(long, default_value_t = 1)]
        wal_in_flight: usize,
        #[arg(long, default_value_t = 256)]
        concurrency: usize,
        #[arg(long, default_value_t = 300)]
        l0_flush_secs: u64,
    },
    /// Run distributed KV benchmarks against a live cluster.
    Bench {
        /// Comma-separated PM endpoints (`host:port,...`).
        #[arg(long)]
        pm: String,
        #[arg(long, default_value_t = 6)]
        ranges: usize,
        #[arg(long, default_value_t = 32)]
        concurrency: usize,
        #[arg(long, default_value_t = 1000)]
        ops: usize,
        #[arg(long, default_value_t = 1024)]
        value_bytes: usize,
        /// Workload filter: `all`, `put`, `get`, `multi_get`, `cas`, `scan`, `concurrent`, `sizes`, `profile_rw`, `profile_put`.
        #[arg(long, default_value = "all")]
        workload: String,
        /// Duration in seconds for `profile_rw` or `profile_put` sustained load.
        #[arg(long, default_value_t = 15)]
        duration_secs: u64,
    },
}

fn range_prefix(idx: usize) -> String {
    format!("r{idx:03}/")
}

fn key_in_range(range_idx: usize, key_id: usize) -> Key {
    Key::new(
        TABLE,
        NS,
        format!("r{range_idx:03}/k-{key_id:06}"),
        Bytes::from_static(b"v"),
    )
}

async fn pm_execute(endpoint: &str, pm: &Managers, change: Change) {
    let dir = pm.directory().await.expect("pm directory");
    let cmd = Command {
        term: dir.term,
        request: Uuid::new_v4(),
        expected_revision: dir.map.revision,
        change,
    };
    let body = pm_codec::encode_control_request(&PmControlRequest {
        deadline_ms: None,
        request: PmRequest::Execute(cmd),
    });
    let mut io = TcpStream::connect(endpoint).await.expect("connect PM");
    io.write_u32(body.len() as u32).await.unwrap();
    io.write_all(&body).await.unwrap();
    let n = io.read_u32().await.unwrap() as usize;
    let mut buf = vec![0u8; n];
    io.read_exact(&mut buf).await.unwrap();
    let reply = pm_codec::decode_control_reply(&buf).expect("decode PM reply");
    match reply {
        PmReply::Outcome(Ok(_)) => {}
        other => panic!("PM execute failed: {other:?}"),
    }
}

fn print_row(
    name: &str,
    ops: usize,
    bytes: usize,
    errors: usize,
    elapsed: Duration,
    hist: &Histogram<u64>,
) {
    let secs = elapsed.as_secs_f64().max(1e-9);
    let ops_sec = ops as f64 / secs;
    let mb_sec = (bytes as f64 / (1024.0 * 1024.0)) / secs;
    let err_pct = if ops == 0 {
        0.0
    } else {
        (errors as f64 / ops as f64) * 100.0
    };
    println!(
        "| {name:<34} | {ops:>7} | {ops_sec:>9.1} | {mb_sec:>7.2} | {:>7.3} | {:>7.3} | {:>7.3} | {:>7.3} | {:>7.3} | {err_pct:>5.2}% |",
        hist.value_at_quantile(0.50) as f64 / 1000.0,
        hist.value_at_quantile(0.95) as f64 / 1000.0,
        hist.value_at_quantile(0.99) as f64 / 1000.0,
        hist.value_at_quantile(0.999) as f64 / 1000.0,
        hist.max() as f64 / 1000.0,
    );
}

#[tokio::main(worker_threads = 8)]
async fn main() {
    let cli = Cli::parse();
    match cli.cmd {
        Cmd::Bootstrap {
            pm,
            ranges,
            binding_template,
            servers,
        } => {
            let managers = Managers {
                cluster: cli.cluster.clone(),
                endpoints: vec![pm.clone()],
                lifecycle_endpoints: vec![pm.replace(":7900", ":7901")],
            };
            let mut parsed_servers = Vec::new();
            for entry in servers.split(',').filter(|s| !s.is_empty()) {
                let parts: Vec<&str> = entry.split('=').collect();
                assert_eq!(
                    parts.len(),
                    3,
                    "server entry must be id=incarnation=host:port"
                );
                parsed_servers.push(Server {
                    id: parts[0].parse().expect("server id"),
                    incarnation: Uuid::parse_str(parts[1]).expect("incarnation UUID"),
                    endpoint: parts[2].to_string(),
                });
            }
            assert!(!parsed_servers.is_empty());

            let mut specs = Vec::with_capacity(ranges);
            for idx in 0..ranges {
                let pid = (idx + 1) as u64;
                let lower = if idx == 0 {
                    None
                } else {
                    Some(PartitionKey::new(NS, range_prefix(idx)))
                };
                let upper = if idx + 1 == ranges {
                    None
                } else {
                    Some(PartitionKey::new(NS, range_prefix(idx + 1)))
                };
                let binding = binding_template.replace("{id}", &pid.to_string());
                specs.push(PartitionSpec {
                    range: RangePartition {
                        id: PartitionId(pid),
                        table: TABLE,
                        lower,
                        upper,
                    },
                    generation: Uuid::new_v4(),
                    binding,
                    managed_failover: true,
                });
            }
            pm_execute(
                &pm,
                &managers,
                Change::Bootstrap {
                    table: TABLE,
                    partitions: specs,
                },
            )
            .await;
            for s in &parsed_servers {
                pm_execute(&pm, &managers, Change::Register(s.clone())).await;
            }
            for idx in 0..ranges {
                let pid = (idx + 1) as u64;
                let owner = &parsed_servers[idx % parsed_servers.len()];
                pm_execute(
                    &pm,
                    &managers,
                    Change::Assign {
                        partition: PartitionId(pid),
                        expected_epoch: 0,
                        server_id: owner.id,
                        incarnation: owner.incarnation,
                    },
                )
                .await;
            }
            println!(
                "Bootstrapped {ranges} ranges across {} PS servers on PM {pm}",
                parsed_servers.len()
            );
        }

        Cmd::Server {
            pm,
            sm,
            server_id,
            incarnation,
            listen,
            advertise,
            partitions,
            rf,
            storage_class,
            wal_in_flight,
            concurrency,
            l0_flush_secs,
        } => {
            let auth = Auth::new(
                std::env::var(&cli.rpc_key_env)
                    .unwrap_or_else(|_| panic!("missing env {}", cli.rpc_key_env)),
            )
            .expect("valid PS auth key");
            let managers = Managers {
                cluster: cli.cluster.clone(),
                endpoints: pm.split(',').map(str::to_string).collect(),
                lifecycle_endpoints: pm.split(',').map(|s| s.replace(":7900", ":7901")).collect(),
            };
            let sm_addrs: Vec<String> = sm.split(',').map(str::to_string).collect();
            let cluster_client = Arc::new(ClusterClient::new(sm_addrs));
            let sc = match storage_class.to_ascii_lowercase().as_str() {
                "s3" => WalStorageClass::S3,
                "memory" => WalStorageClass::Memory,
                _ => WalStorageClass::JournalS3,
            };
            let part_ids: Vec<u64> = partitions
                .split(',')
                .filter(|s| !s.is_empty())
                .map(|s| s.parse().expect("partition id"))
                .collect();
            let srv = Server {
                id: server_id,
                incarnation,
                endpoint: advertise,
            };
            let host_cfg = HostConfig {
                server: srv,
                listen: listen.clone(),
                replication_factor: rf,
                max_in_flight: wal_in_flight.clamp(1, 5),
                keepalive_ms: 60_000,
                concurrency,
                l0_flush_interval_secs: l0_flush_secs,
                storage_class: sc,
                failure_domain: String::new(),
                capacity_ranges: 0,
                receipt_ttl_ms: 0,
                slatedb: partition_server::SlateDbConfig::default(),
                db_cache: None,
            };

            let listener = TcpListener::bind(&listen).await.expect("bind PS listener");
            let ps = Arc::new(PartitionServer::new(concurrency).expect("new PartitionServer"));
            let session = Uuid::new_v4();

            for &pid in &part_ids {
                let d = managers.directory().await.expect("pm directory");
                let pending = d
                    .pending
                    .get(&pid)
                    .unwrap_or_else(|| panic!("partition {pid} not pending"))
                    .clone();
                let a = &pending.assignment;
                managers
                    .reconcile(
                        Change::Claim {
                            partition: a.range.id,
                            operation: pending.operation,
                            session,
                            incarnation: a.incarnation,
                        },
                        |dir: &Directory| {
                            Ok(dir
                                .pending
                                .get(&pid)
                                .is_some_and(|e| e.session == Some(session)))
                        },
                    )
                    .await
                    .expect("claim partition");
                let loaded = host_cfg
                    .load_managed(
                        &d.map,
                        a.clone(),
                        &cli.cluster,
                        cluster_client.clone(),
                        None,
                    )
                    .await
                    .expect("load partition store");
                managers
                    .reconcile(
                        Change::Ready {
                            partition: a.range.id,
                            epoch: a.epoch,
                            server_id: a.server_id,
                            incarnation: a.incarnation,
                            session,
                            operation: pending.operation,
                            recovery: loaded.recovery.clone(),
                        },
                        |dir: &Directory| {
                            Ok(dir.map.routes.get(&pid) == Some(a)
                                && dir.sessions.get(&pid) == Some(&session))
                        },
                    )
                    .await
                    .expect("ready partition");
                ps.activate(loaded, Instant::now() + GRANT)
                    .await
                    .expect("activate partition");
            }

            let listener_task = ps.listen(listener, auth);
            println!(
                "PS server_id={server_id} listening on {listen} hosting ranges {:?} (rf={rf}, sc={sc:?}, wal_in_flight={wal_in_flight})",
                part_ids
            );

            // Background serving-grant renewal loop.
            let stop = Arc::new(AtomicBool::new(false));
            let stop_c = Arc::clone(&stop);
            let ps_c = Arc::clone(&ps);
            let pm_c = managers.clone();
            let renew_task = tokio::spawn(async move {
                let mut tick = tokio::time::interval(Duration::from_millis(500));
                tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
                while !stop_c.load(Ordering::Relaxed) {
                    tick.tick().await;
                    let start = Instant::now();
                    if let Ok(Ok(d)) =
                        tokio::time::timeout(Duration::from_secs(2), pm_c.directory()).await
                    {
                        let _ = ps_c.renew(session, Some((&d, start)));
                    }
                }
            });

            // Wait for SIGINT or SIGTERM, then print per-shard telemetry and shut down cleanly.
            #[cfg(unix)]
            {
                let mut sigterm =
                    tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate())
                        .unwrap();
                tokio::select! {
                    _ = tokio::signal::ctrl_c() => {}
                    _ = sigterm.recv() => {}
                }
            }
            #[cfg(not(unix))]
            {
                let _ = tokio::signal::ctrl_c().await;
            }

            stop.store(true, Ordering::Relaxed);
            let _ = renew_task.await;
            let snap = ps.metrics_snapshot();
            println!("=== PS {server_id} Final Telemetry ===");
            for sh in &snap.shards {
                let avg_ms = if sh.await_durable_count == 0 {
                    0.0
                } else {
                    (sh.await_durable_us_total as f64 / sh.await_durable_count as f64) / 1000.0
                };
                println!(
                    "PS {server_id} Range {}: writes={} reads={} scans={} conflicts={} await_durable_avg={:.3}ms await_durable_max={:.3}ms rev={}",
                    sh.partition_id,
                    sh.writes_total,
                    sh.reads_total,
                    sh.scans_total,
                    sh.conflicts_total,
                    avg_ms,
                    sh.await_durable_max_us as f64 / 1000.0,
                    sh.current_revision,
                );
            }
            listener_task.abort();
            let _ = ps.close().await;
        }

        Cmd::Bench {
            pm,
            ranges,
            concurrency,
            ops,
            value_bytes,
            workload,
            duration_secs,
        } => {
            let auth = Auth::new(
                std::env::var(&cli.rpc_key_env)
                    .unwrap_or_else(|_| panic!("missing env {}", cli.rpc_key_env)),
            )
            .expect("valid PS auth key");
            let managers = Managers {
                cluster: cli.cluster.clone(),
                endpoints: pm.split(',').map(str::to_string).collect(),
                lifecycle_endpoints: pm.split(',').map(|s| s.replace(":7900", ":7901")).collect(),
            };
            let dir = managers.directory().await.expect("pm directory");
            assert_eq!(
                dir.map.routes.len(),
                ranges,
                "expected {ranges} active routes in PM, got {}",
                dir.map.routes.len()
            );
            let client =
                PartitionClient::routed(managers, dir.map, None, auth, 10_000).expect("routed kv");
            let payload = Bytes::from(vec![b'x'; value_bytes]);

            // Warm up all ranges + pooled connections.
            for r in 0..ranges {
                client
                    .put(Uuid::new_v4(), key_in_range(r, 0), payload.clone())
                    .await
                    .expect("warmup put");
                let _ = client.get(&key_in_range(r, 0)).await.expect("warmup get");
            }
            let warm_refreshes_start = client.router_metrics().unwrap().pm_map_refreshes_total;
            let wl = workload.to_ascii_lowercase();
            let run_sec = |s: &str| wl == "all" || wl == s;

            println!(
                "\n=== 3-Host Distributed KV Benchmark (ranges={ranges}, concurrency={concurrency}, val={value_bytes}B, workload={wl}) ==="
            );
            println!(
                "| {:<34} | {:>7} | {:>9} | {:>7} | {:>7} | {:>7} | {:>7} | {:>7} | {:>7} | {:>6} |",
                "Workload",
                "Ops",
                "ops/s",
                "MB/s",
                "p50 ms",
                "p95 ms",
                "p99 ms",
                "p99.9ms",
                "max ms",
                "Err%"
            );
            println!("|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|");

            // Range 0 = tx1 (loopback TCP), Range 1 = tx2 (remote NIC ~0.45ms RTT), Range 2 = tx3 (remote NIC ~0.20ms RTT)
            if run_sec("put") {
                for (label, r_idx) in [
                    ("put tx1-tcp (1-thread)", 0usize),
                    ("put tx2-remote (1-thread)", 1usize),
                    ("put tx3-remote (1-thread)", 2usize.min(ranges - 1)),
                ] {
                    let mut h = Histogram::<u64>::new(3).unwrap();
                    let mut errs = 0usize;
                    let t0 = Instant::now();
                    for i in 0..ops {
                        let s = Instant::now();
                        if client
                            .put(Uuid::new_v4(), key_in_range(r_idx, i % 64), payload.clone())
                            .await
                            .is_err()
                        {
                            errs += 1;
                        }
                        let _ = h.record(s.elapsed().as_micros() as u64);
                    }
                    print_row(label, ops, ops * value_bytes, errs, t0.elapsed(), &h);
                }
            }

            // Ensure 64 keys/range exist for get / multi_get / scan / profile_rw.
            if wl == "all"
                || wl == "get"
                || wl == "multi_get"
                || wl == "scan"
                || wl == "concurrent"
                || wl == "profile_rw"
            {
                let mut seed_futs = Vec::new();
                for r in 0..ranges {
                    let c = client.clone();
                    let p = payload.clone();
                    seed_futs.push(tokio::spawn(async move {
                        for k in 0..64 {
                            let _ = c.put(Uuid::new_v4(), key_in_range(r, k), p.clone()).await;
                        }
                    }));
                }
                for f in seed_futs {
                    f.await.unwrap();
                }
            }

            if run_sec("get") {
                let read_ops = ops * 2;
                for (label, r_idx) in [
                    ("get tx1-tcp (1-thread)", 0usize),
                    ("get tx2-remote (1-thread)", 1usize),
                    ("get tx3-remote (1-thread)", 2usize.min(ranges - 1)),
                ] {
                    let mut h = Histogram::<u64>::new(3).unwrap();
                    let mut errs = 0usize;
                    let t0 = Instant::now();
                    for i in 0..read_ops {
                        let s = Instant::now();
                        match client.get(&key_in_range(r_idx, i % 64)).await {
                            Ok(Some(_)) => {}
                            _ => errs += 1,
                        }
                        let _ = h.record(s.elapsed().as_micros() as u64);
                    }
                    print_row(
                        label,
                        read_ops,
                        read_ops * value_bytes,
                        errs,
                        t0.elapsed(),
                        &h,
                    );
                }
            }

            if run_sec("multi_get") {
                let keys: Vec<Key> = (0..18).map(|i| key_in_range(i % ranges, i)).collect();
                let mut h = Histogram::<u64>::new(3).unwrap();
                let mut errs = 0usize;
                let t0 = Instant::now();
                for _ in 0..ops {
                    let s = Instant::now();
                    match client.multi_get(&keys).await {
                        Ok(rows) if rows.len() == 18 && rows.iter().all(Option::is_some) => {}
                        _ => errs += 1,
                    }
                    let _ = h.record(s.elapsed().as_micros() as u64);
                }
                print_row(
                    "multi_get 18-key 3-host fanout",
                    ops,
                    ops * 18 * value_bytes,
                    errs,
                    t0.elapsed(),
                    &h,
                );
            }

            if run_sec("cas") {
                let cas_ops = (ops / 2).max(100);
                let k = key_in_range(1, 999);
                let mut rev = client
                    .put(Uuid::new_v4(), k.clone(), payload.clone())
                    .await
                    .unwrap();
                let mut h = Histogram::<u64>::new(3).unwrap();
                let mut errs = 0usize;
                let t0 = Instant::now();
                for _ in 0..cas_ops {
                    let s = Instant::now();
                    match client
                        .compare_and_set(Uuid::new_v4(), k.clone(), rev, payload.clone())
                        .await
                    {
                        Ok(next) => rev = next,
                        Err(_) => errs += 1,
                    }
                    let _ = h.record(s.elapsed().as_micros() as u64);
                }
                print_row(
                    "cas tx2-remote (1-thread)",
                    cas_ops,
                    cas_ops * value_bytes,
                    errs,
                    t0.elapsed(),
                    &h,
                );
            }

            if run_sec("scan") {
                let scan_ops = (ops / 5).max(30);
                for (label, prefix, expected) in [
                    (
                        "scan 1-range tx2 (64 keys)",
                        Bytes::from(range_prefix(1)),
                        64usize,
                    ),
                    ("scan all 6 ranges 3-host", Bytes::new(), ranges * 64),
                ] {
                    let query = Query {
                        table: TABLE,
                        scan: Scan::Prefix {
                            namespace: NS,
                            prefix,
                        },
                    };
                    let mut h = Histogram::<u64>::new(3).unwrap();
                    let mut errs = 0usize;
                    let mut total_rows = 0usize;
                    let t0 = Instant::now();
                    for _ in 0..scan_ops {
                        let s = Instant::now();
                        let mut cursor = None;
                        let mut rows = 0usize;
                        let mut ok = true;
                        loop {
                            match client
                                .scan(
                                    query.clone(),
                                    PageLimit {
                                        items: 64,
                                        bytes: 1024 * 1024,
                                    },
                                    cursor,
                                )
                                .await
                            {
                                Ok(page) => {
                                    rows += page.rows.len();
                                    cursor = page.next;
                                    if cursor.is_none() {
                                        break;
                                    }
                                }
                                Err(_) => {
                                    ok = false;
                                    break;
                                }
                            }
                        }
                        if !ok || rows < expected {
                            errs += 1;
                        }
                        total_rows += rows;
                        let _ = h.record(s.elapsed().as_micros() as u64);
                    }
                    print_row(
                        label,
                        scan_ops,
                        total_rows * value_bytes,
                        errs,
                        t0.elapsed(),
                        &h,
                    );
                }
            }

            if run_sec("concurrent") {
                let per_w = (ops / concurrency).max(50);
                let total_ops = per_w * concurrency;

                // 1. Concurrent puts across all 6 ranges / 3 hosts
                {
                    let t0 = Instant::now();
                    let mut tasks = Vec::with_capacity(concurrency);
                    for w in 0..concurrency {
                        let c = client.clone();
                        let val = payload.clone();
                        tasks.push(tokio::spawn(async move {
                            let mut lats = Vec::with_capacity(per_w);
                            let mut errs = 0usize;
                            for i in 0..per_w {
                                let r = (w + i) % ranges;
                                let s = Instant::now();
                                if c.put(
                                    Uuid::new_v4(),
                                    key_in_range(r, 1000 + w * 100 + (i % 16)),
                                    val.clone(),
                                )
                                .await
                                .is_err()
                                {
                                    errs += 1;
                                }
                                lats.push(s.elapsed().as_micros() as u64);
                            }
                            (lats, errs)
                        }));
                    }
                    let mut h = Histogram::<u64>::new(3).unwrap();
                    let mut errs = 0usize;
                    for t in tasks {
                        let (lats, e) = t.await.unwrap();
                        errs += e;
                        for v in lats {
                            let _ = h.record(v);
                        }
                    }
                    print_row(
                        &format!("concurrent put ({concurrency}w, {ranges}r)"),
                        total_ops,
                        total_ops * value_bytes,
                        errs,
                        t0.elapsed(),
                        &h,
                    );
                }

                // 2. Concurrent 80/20 R/W across all 6 ranges / 3 hosts
                {
                    let mix_per_w = per_w * 2;
                    let mix_total = mix_per_w * concurrency;
                    let t0 = Instant::now();
                    let mut tasks = Vec::with_capacity(concurrency);
                    for w in 0..concurrency {
                        let c = client.clone();
                        let val = payload.clone();
                        tasks.push(tokio::spawn(async move {
                            let mut lats = Vec::with_capacity(mix_per_w);
                            let mut errs = 0usize;
                            for i in 0..mix_per_w {
                                let r = (w + i) % ranges;
                                let s = Instant::now();
                                let ok = if i % 5 == 0 {
                                    c.put(Uuid::new_v4(), key_in_range(r, i % 64), val.clone())
                                        .await
                                        .is_ok()
                                } else {
                                    matches!(c.get(&key_in_range(r, i % 64)).await, Ok(Some(_)))
                                };
                                if !ok {
                                    errs += 1;
                                }
                                lats.push(s.elapsed().as_micros() as u64);
                            }
                            (lats, errs)
                        }));
                    }
                    let mut h = Histogram::<u64>::new(3).unwrap();
                    let mut errs = 0usize;
                    for t in tasks {
                        let (lats, e) = t.await.unwrap();
                        errs += e;
                        for v in lats {
                            let _ = h.record(v);
                        }
                    }
                    print_row(
                        &format!("concurrent 80/20 R/W ({concurrency}w)"),
                        mix_total,
                        mix_total * value_bytes,
                        errs,
                        t0.elapsed(),
                        &h,
                    );
                }

                // 3. Hot single remote range on tx2 (Range 1)
                {
                    let t0 = Instant::now();
                    let mut tasks = Vec::with_capacity(concurrency);
                    for _ in 0..concurrency {
                        let c = client.clone();
                        let val = payload.clone();
                        tasks.push(tokio::spawn(async move {
                            let mut lats = Vec::with_capacity(per_w);
                            let mut errs = 0usize;
                            for i in 0..per_w {
                                let s = Instant::now();
                                if c.put(
                                    Uuid::new_v4(),
                                    key_in_range(1, 5000 + (i % 4)),
                                    val.clone(),
                                )
                                .await
                                .is_err()
                                {
                                    errs += 1;
                                }
                                lats.push(s.elapsed().as_micros() as u64);
                            }
                            (lats, errs)
                        }));
                    }
                    let mut h = Histogram::<u64>::new(3).unwrap();
                    let mut errs = 0usize;
                    for t in tasks {
                        let (lats, e) = t.await.unwrap();
                        errs += e;
                        for v in lats {
                            let _ = h.record(v);
                        }
                    }
                    print_row(
                        &format!("hot-range put tx2 ({concurrency}w)"),
                        total_ops,
                        total_ops * value_bytes,
                        errs,
                        t0.elapsed(),
                        &h,
                    );
                }
            }

            if run_sec("sizes") {
                let size_ops = (ops / 5).max(50);
                for sz in [256usize, 1024, 16 * 1024, 64 * 1024, 128 * 1024] {
                    let val = Bytes::from(vec![b'z'; sz]);
                    let mut h = Histogram::<u64>::new(3).unwrap();
                    let mut errs = 0usize;
                    let t0 = Instant::now();
                    for i in 0..size_ops {
                        let s = Instant::now();
                        if client
                            .put(Uuid::new_v4(), key_in_range(1, 9000 + (i % 8)), val.clone())
                            .await
                            .is_err()
                        {
                            errs += 1;
                        }
                        let _ = h.record(s.elapsed().as_micros() as u64);
                    }
                    let label = if sz >= 1024 {
                        format!("remote put tx2 ({} KiB)", sz / 1024)
                    } else {
                        format!("remote put tx2 ({sz} B)")
                    };
                    print_row(&label, size_ops, size_ops * sz, errs, t0.elapsed(), &h);
                }
            }

            // Sustained profiling workloads (`profile_put` or `profile_rw`) for `perf record`.
            if wl == "profile_put" || wl == "profile_rw" {
                let stop = Arc::new(AtomicBool::new(false));
                let stop_timer = Arc::clone(&stop);
                tokio::spawn(async move {
                    tokio::time::sleep(Duration::from_secs(duration_secs)).await;
                    stop_timer.store(true, Ordering::Relaxed);
                });
                let write_only = wl == "profile_put";
                let t0 = Instant::now();
                let mut tasks = Vec::with_capacity(concurrency);
                for w in 0..concurrency {
                    let c = client.clone();
                    let val = payload.clone();
                    let stop = Arc::clone(&stop);
                    tasks.push(tokio::spawn(async move {
                        let mut h = Histogram::<u64>::new(3).unwrap();
                        let mut count = 0usize;
                        let mut errs = 0usize;
                        let mut i = 0usize;
                        while !stop.load(Ordering::Relaxed) {
                            let r = (w + i) % ranges;
                            let s = Instant::now();
                            let ok = if write_only || i.is_multiple_of(5) {
                                c.put(Uuid::new_v4(), key_in_range(r, i % 64), val.clone())
                                    .await
                                    .is_ok()
                            } else {
                                matches!(c.get(&key_in_range(r, i % 64)).await, Ok(Some(_)))
                            };
                            if !ok {
                                errs += 1;
                            }
                            let _ = h.record(s.elapsed().as_micros() as u64);
                            count += 1;
                            i += 1;
                        }
                        (count, errs, h)
                    }));
                }
                let mut total_ops = 0usize;
                let mut total_errs = 0usize;
                let mut merged = Histogram::<u64>::new(3).unwrap();
                for t in tasks {
                    let (c, e, h) = t.await.unwrap();
                    total_ops += c;
                    total_errs += e;
                    merged.add(&h).unwrap();
                }
                print_row(
                    &format!("{wl} ({concurrency}w, {duration_secs}s)"),
                    total_ops,
                    total_ops * value_bytes,
                    total_errs,
                    t0.elapsed(),
                    &merged,
                );
            }

            let rm = client.router_metrics().unwrap();
            println!(
                "\nRouter telemetry: local={} remote={} pm_refreshes_warm={} retries={} scan_pages={} scan_fanout={}",
                rm.local_requests_total,
                rm.remote_requests_total,
                rm.pm_map_refreshes_total - warm_refreshes_start,
                rm.retries_total,
                rm.scan_pages_total,
                rm.scan_range_fanout_total,
            );
        }
    }
}
