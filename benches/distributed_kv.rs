//! Distributed Broker KV Performance & Profiling Benchmark
//!
//! Spins up a self-contained multi-server distributed KV cluster in-process:
//! - Single-voter Raft `StreamManager` + RF `JournalS3` `ExtentNode`s
//! - Single-voter Raft `PartitionManager`
//! - `KV_BENCH_SERVERS` (default `2`) `PartitionServer` hosts serving `KV_BENCH_RANGES` (default `4`)
//!   non-overlapping ordered ranges over pooled FlatBuffers/HMAC TCP connections
//! - Routed `broker_kv::PartitionClient` exercising both direct local dispatch and remote RPCs
//!
//! Profiles and measures:
//! - Local vs. remote point `put`, `get`, and `compare_and_set` (isolating RPC/HMAC overhead)
//! - Multi-range `multi_get` (16 keys across all ranges) and distributed `scan` (`Scan::Prefix`)
//! - Multi-worker concurrent scaling (write-only across ranges, 80/20 mixed, hot-range contention)
//! - Payload size sweep (`256 B`, `1 KiB`, `16 KiB`, `64 KiB`, `128 KiB`)
//! - Separated per-shard `await_durable` latency vs. end-to-end client latency and router metrics
//!
//! Zero external MySQL dependency — suitable for standalone profiling (`perf` / `flamegraph`).
//!
//! Run with:
//! ```sh
//! cargo bench --locked --bench distributed_kv
//! ```
//!
//! Optional environment overrides:
//! - `KV_BENCH_RF=2` (1..=3)
//! - `KV_BENCH_SERVERS=2`
//! - `KV_BENCH_RANGES=4`
//! - `KV_BENCH_CONCURRENCY=8`
//! - `KV_BENCH_OPS=500`
//! - `KV_BENCH_VALUE_BYTES=1024`
//! - `KV_BENCH_WAL_IN_FLIGHT=1` (1..=5)
//! - `KV_BENCH_WORKLOAD=all` (`all|put|get|multi_get|cas|scan|concurrent|sizes`)

use std::sync::Arc;
use std::time::{Duration, Instant};

use broker_kv::{
    Key, Managers, PageLimit, PartitionClient, PartitionId, PartitionKey, Query, RangePartition,
    Scan, TableId,
    control::{Change, Command, PartitionSpec, Server},
    rpc::Auth,
};
use bytes::Bytes;
use client::ClusterClient;
use common::config::{
    ExtentNodeConfig, MetadataBackendKind, ObjectStorageConfig, PartitionManagerConfig, RaftConfig,
    RaftPeerConfig, StreamManagerConfig,
};
use extent_node::ExtentNode;
use hdrhistogram::Histogram;
use partition_manager::PartitionManager;
use partition_server::{
    GRANT, HostConfig, HostedRange, OpenMode, PartitionServer, WalStorageClass,
};
use stream_manager::StreamManager;
use tempfile::TempDir;
use tokio::net::TcpListener;
use tokio::task::JoinHandle;
use uuid::Uuid;

#[cfg(not(target_env = "msvc"))]
use tikv_jemallocator::Jemalloc;

#[cfg(not(target_env = "msvc"))]
#[global_allocator]
static GLOBAL: Jemalloc = Jemalloc;

const BENCH_CLUSTER: &str = "distributed-kv-bench";
const TABLE: TableId = TableId(1);
const NS: u16 = 1;

struct BenchParams {
    rf: u8,
    servers: usize,
    ranges: usize,
    concurrency: usize,
    ops: usize,
    value_bytes: usize,
    wal_in_flight: usize,
    storage_class: WalStorageClass,
    workload: String,
}

impl BenchParams {
    fn from_env() -> Self {
        let parse_usize = |k: &str, default: usize| {
            std::env::var(k)
                .ok()
                .and_then(|v| v.parse::<usize>().ok())
                .filter(|&n| n > 0)
                .unwrap_or(default)
        };
        let servers = parse_usize("KV_BENCH_SERVERS", 2).max(2);
        let ranges = parse_usize("KV_BENCH_RANGES", 4).max(servers);
        let storage_class = match std::env::var("KV_BENCH_STORAGE_CLASS")
            .unwrap_or_else(|_| "journal_s3".to_string())
            .to_ascii_lowercase()
            .as_str()
        {
            "s3" => WalStorageClass::S3,
            "memory" => WalStorageClass::Memory,
            _ => WalStorageClass::JournalS3,
        };
        Self {
            rf: (parse_usize("KV_BENCH_RF", 2).clamp(1, 3)) as u8,
            servers,
            ranges,
            concurrency: parse_usize("KV_BENCH_CONCURRENCY", 8),
            ops: parse_usize("KV_BENCH_OPS", 500),
            value_bytes: parse_usize("KV_BENCH_VALUE_BYTES", 1024),
            wal_in_flight: parse_usize("KV_BENCH_WAL_IN_FLIGHT", 1).clamp(1, 5),
            storage_class,
            workload: std::env::var("KV_BENCH_WORKLOAD")
                .unwrap_or_else(|_| "all".to_string())
                .to_ascii_lowercase(),
        }
    }

    fn run_section(&self, name: &str) -> bool {
        self.workload == "all" || self.workload == name
    }
}

fn free_addr() -> String {
    let l = std::net::TcpListener::bind("127.0.0.1:0").expect("bind ephemeral port");
    l.local_addr().unwrap().to_string()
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
        "| {name:<32} | {ops:>6} | {ops_sec:>9.1} | {mb_sec:>7.2} | {:>7.3} | {:>7.3} | {:>7.3} | {:>7.3} | {:>7.3} | {err_pct:>5.2}% |",
        hist.value_at_quantile(0.50) as f64 / 1000.0,
        hist.value_at_quantile(0.95) as f64 / 1000.0,
        hist.value_at_quantile(0.99) as f64 / 1000.0,
        hist.value_at_quantile(0.999) as f64 / 1000.0,
        hist.max() as f64 / 1000.0,
    );
}

struct HostedNode {
    server: Server,
    ps: Arc<PartitionServer>,
    listener_task: JoinHandle<()>,
    client: PartitionClient,
}

async fn pm_exec(pm: &PartitionManager, change: Change) {
    let view = pm.view().await.expect("pm view");
    let res = pm
        .execute(Command {
            term: view.term,
            request: Uuid::new_v4(),
            expected_revision: view.catalog.map.revision,
            change,
        })
        .await
        .expect("pm execute");
    assert!(res.is_ok(), "PM command rejected: {res:?}");
}

#[tokio::main(worker_threads = 8)]
async fn main() {
    let params = BenchParams::from_env();
    let tmp = TempDir::new().expect("create bench tempdir");
    let extents_dir = tmp.path().join("extents");
    let kv_dir = tmp.path().join("kv");
    std::fs::create_dir_all(&extents_dir).unwrap();
    std::fs::create_dir_all(&kv_dir).unwrap();

    // 1. Start single-voter Raft StreamManager (zero MySQL dependency).
    let sm_port_l = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let sm_port = sm_port_l.local_addr().unwrap().port();
    drop(sm_port_l);
    let sm_raft_addr = free_addr();
    let sm_raft_port: u16 = sm_raft_addr.rsplit(':').next().unwrap().parse().unwrap();
    let sm_addr = format!("127.0.0.1:{sm_port}");

    let sm = StreamManager::start(StreamManagerConfig {
        bind_ip: "127.0.0.1".into(),
        advertise_ip: "127.0.0.1".into(),
        port: sm_port,
        health_port: 0,
        controller_interval_ms: 500,
        leadership_lease_duration_secs: 10,
        metadata_backend: MetadataBackendKind::Raft,
        raft: RaftConfig {
            raft_node_id: 1,
            raft_port: sm_raft_port,
            raft_data_dir: tmp.path().join("sm-raft").to_string_lossy().into_owned(),
            raft_peers: vec![RaftPeerConfig {
                node_id: 1,
                raft_addr: sm_raft_addr,
                rpc_addr: sm_addr.clone(),
            }],
            ..Default::default()
        },
        ..Default::default()
    })
    .await;

    let sm_meta = sm.metadata_store();
    let deadline = Instant::now() + Duration::from_secs(15);
    while !matches!(sm_meta.get_leader().await, Ok(Some(_))) {
        assert!(
            Instant::now() < deadline,
            "SM Raft leader election timed out"
        );
        tokio::time::sleep(Duration::from_millis(50)).await;
    }

    // 2. Start RF JournalS3 ExtentNodes.
    let extents_url = url::Url::from_directory_path(&extents_dir)
        .unwrap()
        .to_string();
    let mut ens = Vec::with_capacity(params.rf as usize);
    for idx in 1..=params.rf {
        ens.push(
            ExtentNode::start(ExtentNodeConfig {
                node_id: format!("en-kv-bench-{idx}"),
                bind_ip: "127.0.0.1".into(),
                port: 0,
                metrics_port: 0,
                stream_manager_addrs: vec![sm_addr.clone()],
                heartbeat_interval_ms: 1_000,
                flush_interval_secs: 600,
                object_storage: ObjectStorageConfig {
                    object_store_url: extents_url.clone(),
                    s3_namespace: "kv-bench".into(),
                    ..Default::default()
                },
                journal_path: tmp
                    .path()
                    .join(format!("journal-{idx}"))
                    .to_string_lossy()
                    .into_owned(),
                journal_size_bytes: 128 * 1024 * 1024,
                journal_io_depth: 32,
                journal_direct_io: true,
                ..Default::default()
            })
            .await,
        );
    }
    while sm_meta
        .get_alive_nodes()
        .await
        .map(|n| n.len())
        .unwrap_or(0)
        < params.rf as usize
    {
        assert!(Instant::now() < deadline, "ExtentNodes failed to register");
        tokio::time::sleep(Duration::from_millis(50)).await;
    }

    // 3. Start single-voter Raft PartitionManager and bootstrap `params.ranges` ranges across
    //    `params.servers` PartitionServer hosts.
    let pm_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let pm_addr = pm_listener.local_addr().unwrap().to_string();
    let pm = Arc::new(
        PartitionManager::start(PartitionManagerConfig {
            listen: pm_addr.clone(),
            cluster: BENCH_CLUSTER.into(),
            metadata_backend: MetadataBackendKind::Raft,
            raft_bootstrap: true,
            raft: RaftConfig {
                raft_node_id: 1,
                raft_data_dir: tmp.path().join("pm-raft").to_string_lossy().into_owned(),
                raft_peers: vec![RaftPeerConfig {
                    node_id: 1,
                    raft_addr: free_addr(),
                    rpc_addr: String::new(),
                }],
                ..Default::default()
            },
            ..Default::default()
        })
        .await
        .unwrap(),
    );
    let pm_task = {
        let pm_c = pm.clone();
        tokio::spawn(async move {
            let _ = partition_manager::serve(pm_listener, pm_c).await;
        })
    };
    while pm.view().await.is_err() {
        tokio::time::sleep(Duration::from_millis(50)).await;
    }

    let mut specs = Vec::with_capacity(params.ranges);
    for idx in 0..params.ranges {
        let pid = (idx + 1) as u64;
        let dir = kv_dir.join(format!("range-{pid}"));
        std::fs::create_dir_all(&dir).unwrap();
        let lower = if idx == 0 {
            None
        } else {
            Some(PartitionKey::new(NS, range_prefix(idx)))
        };
        let upper = if idx + 1 == params.ranges {
            None
        } else {
            Some(PartitionKey::new(NS, range_prefix(idx + 1)))
        };
        specs.push(PartitionSpec {
            range: RangePartition {
                id: PartitionId(pid),
                table: TABLE,
                lower,
                upper,
            },
            generation: Uuid::new_v4(),
            binding: url::Url::from_directory_path(&dir).unwrap().to_string(),
            managed_failover: !matches!(params.storage_class, WalStorageClass::Memory),
        });
    }
    pm_exec(
        &pm,
        Change::Bootstrap {
            table: TABLE,
            partitions: specs,
        },
    )
    .await;

    let auth = Auth::new(format!(
        "{}{}",
        Uuid::new_v4().simple(),
        Uuid::new_v4().simple()
    ))
    .unwrap();
    let cluster_client = Arc::new(ClusterClient::new(vec![sm_addr.clone()]));
    let managers = Managers {
        cluster: BENCH_CLUSTER.into(),
        endpoints: vec![pm_addr.clone()],
    };

    let mut server_listeners = Vec::with_capacity(params.servers);
    let mut servers = Vec::with_capacity(params.servers);
    for idx in 0..params.servers {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let ep = listener.local_addr().unwrap().to_string();
        let srv = Server {
            id: (idx + 1) as u64,
            incarnation: Uuid::new_v4(),
            endpoint: ep,
        };
        pm_exec(&pm, Change::Register(srv.clone())).await;
        server_listeners.push(listener);
        servers.push(srv);
    }

    // Round-robin assign ranges across PS hosts (so host 0 owns range 0, host 1 owns range 1, ...).
    for idx in 0..params.ranges {
        let pid = (idx + 1) as u64;
        let owner = &servers[idx % params.servers];
        pm_exec(
            &pm,
            Change::Assign {
                partition: PartitionId(pid),
                expected_epoch: 0,
                server_id: owner.id,
                incarnation: owner.incarnation,
            },
        )
        .await;
    }

    // Load & activate all ranges on each PS host and grant long-lived serving windows for the run.
    let mut hosted_nodes = Vec::with_capacity(params.servers);
    for (s_idx, (srv, listener)) in servers.into_iter().zip(server_listeners).enumerate() {
        let hosted_ranges: Vec<HostedRange> = (0..params.ranges)
            .filter(|r| r % params.servers == s_idx)
            .map(|r| HostedRange {
                id: (r + 1) as u64,
                mode: OpenMode::Create,
            })
            .collect();
        let host_cfg = HostConfig {
            server: srv.clone(),
            listen: srv.endpoint.clone(),
            partitions: hosted_ranges.clone(),
            replication_factor: params.rf,
            max_in_flight: params.wal_in_flight,
            keepalive_ms: 60_000,
            concurrency: 64,
            l0_flush_interval_secs: 300,
            storage_class: params.storage_class,
            failure_domain: String::new(),
            capacity_ranges: 0,
        };
        let ps = Arc::new(PartitionServer::new(64).unwrap());
        let session = Uuid::new_v4();

        for hr in &hosted_ranges {
            let dir_snap = managers.directory().await.unwrap();
            let pending = dir_snap.pending[&hr.id].clone();
            pm_exec(
                &pm,
                Change::Claim {
                    partition: PartitionId(hr.id),
                    operation: pending.operation,
                    session,
                    incarnation: srv.incarnation,
                },
            )
            .await;
            let loaded = host_cfg
                .load(
                    &dir_snap.map,
                    pending.assignment.clone(),
                    BENCH_CLUSTER,
                    cluster_client.clone(),
                )
                .await
                .unwrap();
            pm_exec(
                &pm,
                Change::Ready {
                    partition: PartitionId(hr.id),
                    epoch: pending.assignment.epoch,
                    server_id: srv.id,
                    incarnation: srv.incarnation,
                    session,
                    operation: pending.operation,
                    recovery: loaded.recovery.clone(),
                },
            )
            .await;
            // Activate with generous grant for benchmark duration (no artificial 5s expiry mid-bench).
            ps.activate(loaded, Instant::now() + GRANT * 120)
                .await
                .unwrap();
        }
        let listener_task = ps.listen(listener, auth.clone());
        hosted_nodes.push((srv, ps, listener_task));
    }

    let final_map = managers.directory().await.unwrap().map;
    let nodes: Vec<HostedNode> = hosted_nodes
        .into_iter()
        .map(|(server, ps, listener_task)| {
            let client = PartitionClient::routed(
                managers.clone(),
                final_map.clone(),
                Some((server.clone(), ps.clone())),
                auth.clone(),
                10_000,
            )
            .unwrap();
            HostedNode {
                server,
                ps,
                listener_task,
                client,
            }
        })
        .collect();

    // Primary benchmark driver sits on Node 0:
    // - Range 0 (`r000/*`) is LOCAL on Node 0
    // - Range 1 (`r001/*`) is REMOTE on Node 1 (pooled FlatBuffers + HMAC TCP)
    let client = nodes[0].client.clone();
    let payload = Bytes::from(vec![b'x'; params.value_bytes]);

    // Warm up every range & pooled TCP connection.
    for r in 0..params.ranges {
        client
            .put(Uuid::new_v4(), key_in_range(r, 0), payload.clone())
            .await
            .unwrap();
        let _ = client.get(&key_in_range(r, 0)).await.unwrap();
    }
    let warm_refreshes_start = client.router_metrics().unwrap().pm_map_refreshes_total;

    println!(
        "\n=== Distributed Broker KV Benchmark (RF={}, {:?}, servers={}, ranges={}, concurrency={}, val={}B, wal_in_flight={}) ===",
        params.rf,
        params.storage_class,
        params.servers,
        params.ranges,
        params.concurrency,
        params.value_bytes,
        params.wal_in_flight,
    );
    println!(
        "| {:<32} | {:>6} | {:>9} | {:>7} | {:>7} | {:>7} | {:>7} | {:>7} | {:>7} | {:>6} |",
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

    // 1. Point PUT (local vs remote)
    if params.run_section("put") {
        for (label, range_idx) in [
            ("put local (1-thread)", 0usize),
            ("put remote (1-thread)", 1usize),
        ] {
            let mut h = Histogram::<u64>::new(3).unwrap();
            let mut errs = 0usize;
            let t0 = Instant::now();
            for i in 0..params.ops {
                let s = Instant::now();
                if client
                    .put(
                        Uuid::new_v4(),
                        key_in_range(range_idx, i % 64),
                        payload.clone(),
                    )
                    .await
                    .is_err()
                {
                    errs += 1;
                }
                let _ = h.record(s.elapsed().as_micros() as u64);
            }
            print_row(
                label,
                params.ops,
                params.ops * params.value_bytes,
                errs,
                t0.elapsed(),
                &h,
            );
        }
    }

    // Ensure 64 keys per range exist for read / multi_get / scan workloads.
    for r in 0..params.ranges {
        for k in 0..64 {
            let _ = client
                .put(Uuid::new_v4(), key_in_range(r, k), payload.clone())
                .await;
        }
    }

    // 2. Point GET (local vs remote)
    if params.run_section("get") {
        let read_ops = params.ops * 4;
        for (label, range_idx) in [
            ("get local (1-thread)", 0usize),
            ("get remote (1-thread)", 1usize),
        ] {
            let mut h = Histogram::<u64>::new(3).unwrap();
            let mut errs = 0usize;
            let t0 = Instant::now();
            for i in 0..read_ops {
                let s = Instant::now();
                match client.get(&key_in_range(range_idx, i % 64)).await {
                    Ok(Some(_)) => {}
                    _ => errs += 1,
                }
                let _ = h.record(s.elapsed().as_micros() as u64);
            }
            print_row(
                label,
                read_ops,
                read_ops * params.value_bytes,
                errs,
                t0.elapsed(),
                &h,
            );
        }
    }

    // 3. Multi-Get spanning all ranges (16 keys/op)
    if params.run_section("multi_get") {
        let mget_ops = params.ops;
        let keys: Vec<Key> = (0..16)
            .map(|i| key_in_range(i % params.ranges, i))
            .collect();
        let mut h = Histogram::<u64>::new(3).unwrap();
        let mut errs = 0usize;
        let t0 = Instant::now();
        for _ in 0..mget_ops {
            let s = Instant::now();
            match client.multi_get(&keys).await {
                Ok(rows) if rows.len() == 16 && rows.iter().all(Option::is_some) => {}
                _ => errs += 1,
            }
            let _ = h.record(s.elapsed().as_micros() as u64);
        }
        print_row(
            "multi_get 16-key cross-range",
            mget_ops,
            mget_ops * 16 * params.value_bytes,
            errs,
            t0.elapsed(),
            &h,
        );
    }

    // 4. Compare-And-Set (local vs remote)
    if params.run_section("cas") {
        let cas_ops = params.ops / 2;
        for (label, range_idx) in [
            ("cas local (1-thread)", 0usize),
            ("cas remote (1-thread)", 1usize),
        ] {
            let k = key_in_range(range_idx, 999);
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
                label,
                cas_ops,
                cas_ops * params.value_bytes,
                errs,
                t0.elapsed(),
                &h,
            );
        }
    }

    // 5. Distributed Prefix Scans (single-range remote vs full-table all-ranges)
    if params.run_section("scan") {
        let scan_ops = (params.ops / 5).max(20);
        for (label, prefix, expected_rows) in [
            (
                "scan 1-range remote (64 keys)",
                Bytes::from(range_prefix(1)),
                64usize,
            ),
            (
                "scan all-ranges (full table)",
                Bytes::new(),
                params.ranges * 64,
            ),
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
                if !ok || rows < expected_rows {
                    errs += 1;
                }
                total_rows += rows;
                let _ = h.record(s.elapsed().as_micros() as u64);
            }
            print_row(
                label,
                scan_ops,
                total_rows * params.value_bytes,
                errs,
                t0.elapsed(),
                &h,
            );
        }
    }

    // 6. Concurrent Multi-Worker Workloads
    if params.run_section("concurrent") {
        let per_worker = (params.ops / params.concurrency).max(50);
        let total_ops = per_worker * params.concurrency;

        // 6a. Concurrent writes sharded across all ranges
        {
            let t0 = Instant::now();
            let mut tasks = Vec::with_capacity(params.concurrency);
            for w in 0..params.concurrency {
                let c = nodes[w % nodes.len()].client.clone();
                let val = payload.clone();
                let n_ranges = params.ranges;
                tasks.push(tokio::spawn(async move {
                    let mut lats = Vec::with_capacity(per_worker);
                    let mut errs = 0usize;
                    for i in 0..per_worker {
                        let r = (w + i) % n_ranges;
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
                &format!(
                    "concurrent put ({}w, {} ranges)",
                    params.concurrency, params.ranges
                ),
                total_ops,
                total_ops * params.value_bytes,
                errs,
                t0.elapsed(),
                &h,
            );
        }

        // 6b. Concurrent mixed 80% get / 20% put across all ranges
        {
            let mixed_per_worker = per_worker * 2;
            let mixed_total = mixed_per_worker * params.concurrency;
            let t0 = Instant::now();
            let mut tasks = Vec::with_capacity(params.concurrency);
            for w in 0..params.concurrency {
                let c = nodes[w % nodes.len()].client.clone();
                let val = payload.clone();
                let n_ranges = params.ranges;
                tasks.push(tokio::spawn(async move {
                    let mut lats = Vec::with_capacity(mixed_per_worker);
                    let mut errs = 0usize;
                    for i in 0..mixed_per_worker {
                        let r = (w + i) % n_ranges;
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
                &format!("concurrent 80/20 R/W ({}w)", params.concurrency),
                mixed_total,
                mixed_total * params.value_bytes,
                errs,
                t0.elapsed(),
                &h,
            );
        }

        // 6c. Hot single-range contention (all workers writing to Range 1 on Server 1)
        {
            let t0 = Instant::now();
            let mut tasks = Vec::with_capacity(params.concurrency);
            for w in 0..params.concurrency {
                let c = nodes[w % nodes.len()].client.clone();
                let val = payload.clone();
                tasks.push(tokio::spawn(async move {
                    let mut lats = Vec::with_capacity(per_worker);
                    let mut errs = 0usize;
                    for i in 0..per_worker {
                        let s = Instant::now();
                        if c.put(Uuid::new_v4(), key_in_range(1, 5000 + (i % 4)), val.clone())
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
                &format!("hot-range put ({}w -> range 1)", params.concurrency),
                total_ops,
                total_ops * params.value_bytes,
                errs,
                t0.elapsed(),
                &h,
            );
        }
    }

    // 7. Payload size sweep on remote PS
    if params.run_section("sizes") {
        let size_ops = (params.ops / 5).max(50);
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
                format!("remote put ({} KiB)", sz / 1024)
            } else {
                format!("remote put ({sz} B)")
            };
            print_row(&label, size_ops, size_ops * sz, errs, t0.elapsed(), &h);
        }
    }

    // 8. Print separated PartitionServer `await_durable` & Router telemetry breakdown.
    let rm = client.router_metrics().unwrap();
    println!("\n=== Client Router Telemetry (Node 0) ===");
    println!(
        "local_reqs={} remote_reqs={} pm_map_refreshes_warm={} retries={} scan_pages={} scan_range_fanout={}",
        rm.local_requests_total,
        rm.remote_requests_total,
        rm.pm_map_refreshes_total - warm_refreshes_start,
        rm.retries_total,
        rm.scan_pages_total,
        rm.scan_range_fanout_total,
    );

    println!("\n=== PartitionServer Per-Shard `await_durable` Breakdown ===");
    for n in &nodes {
        let snap = n.ps.metrics_snapshot();
        for sh in &snap.shards {
            let avg_ms = if sh.await_durable_count == 0 {
                0.0
            } else {
                (sh.await_durable_us_total as f64 / sh.await_durable_count as f64) / 1000.0
            };
            println!(
                "PS {} Range {}: writes={} reads={} scans={} conflicts={} await_durable_avg={:.3}ms await_durable_max={:.3}ms rev={}",
                n.server.id,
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
    }

    // Clean shutdown.
    for n in nodes {
        n.listener_task.abort();
        let _ = n.ps.close().await;
    }
    pm_task.abort();
    let _ = pm.stop().await;
    for en in ens {
        en.stop().await;
    }
    sm.stop().await;
}
