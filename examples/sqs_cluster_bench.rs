//! High-throughput distributed SQS benchmark driver powered by the official
//! `aws-sdk-sqs` Rust SDK (`hyper` + `rustls`/`aws-lc-rs` + SigV4).
//!
//! Eliminates Python Boto3 GIL bottlenecks so multi-host `lake-broker` +
//! `extent-node` clusters can be driven to their true server-side ceiling.
//!
//! Example:
//! ```sh
//! LAKE_SQS_ACCESS_KEY_ID=... LAKE_SQS_SECRET_ACCESS_KEY=... AWS_CA_BUNDLE=cert.pem \
//!   cargo run --release --example sqs_cluster_bench -- \
//!     --endpoints https://172.17.0.9:19324,https://172.17.0.15:19324 \
//!     --mode pipeline --queues 160 --workers 160 --batch 10 --size 1024 --duration-secs 15
//! ```

use std::collections::HashSet;
use std::env;
use std::fs;
use std::path::PathBuf;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::time::{Duration, Instant};

use aws_sdk_sqs::Client;
use aws_sdk_sqs::config::{BehaviorVersion, Credentials, Region, retry::RetryConfig};
use aws_sdk_sqs::types::{DeleteMessageBatchRequestEntry, SendMessageBatchRequestEntry};
use aws_smithy_http_client::Builder as HttpClientBuilder;
use aws_smithy_http_client::tls::{Provider as TlsProvider, TlsContext, TrustStore};
use clap::{Parser, ValueEnum};
use hdrhistogram::Histogram;
use parking_lot::Mutex;
use tokio::task::JoinSet;
use uuid::Uuid;

#[derive(Clone, Copy, Debug, ValueEnum)]
enum Mode {
    /// Phase-separated send -> drain (mirrors `tests/sqs/sdk/workload.py`).
    Drain,
    /// Concurrent producers + consumers for `--duration-secs`, then full drain.
    Pipeline,
    /// Pure send ceiling for `--duration-secs` (skips drain; deletes queues on exit).
    SendOnly,
}

#[derive(Parser, Debug)]
#[command(name = "sqs_cluster_bench")]
#[command(about = "High-throughput distributed SQS benchmark driver using aws-sdk-sqs")]
struct Args {
    /// Comma-separated SQS HTTPS endpoints (one per lake-broker).
    #[arg(long, value_delimiter = ',', required = true)]
    endpoints: Vec<String>,

    /// Path to custom PEM CA bundle (defaults to AWS_CA_BUNDLE env var).
    #[arg(long, env = "AWS_CA_BUNDLE")]
    ca_bundle: Option<PathBuf>,

    /// AWS signing region.
    #[arg(long, default_value = "us-east-1", env = "LAKE_SQS_REGION")]
    region: String,

    /// Environment variable containing the SQS access key ID.
    #[arg(long, default_value = "LAKE_SQS_ACCESS_KEY_ID")]
    access_key_env: String,

    /// Environment variable containing the SQS secret access key.
    #[arg(long, default_value = "LAKE_SQS_SECRET_ACCESS_KEY")]
    secret_key_env: String,

    /// Workload execution mode.
    #[arg(long, value_enum, default_value_t = Mode::Pipeline)]
    mode: Mode,

    /// Total disposable queues created (distributed round-robin across endpoints).
    #[arg(long, default_value_t = 64)]
    queues: usize,

    /// Concurrent worker tasks (for `pipeline`, split 50/50 between producers and consumers).
    #[arg(long, default_value_t = 64)]
    workers: usize,

    /// Entries per SendMessageBatch / ReceiveMessage / DeleteMessageBatch (1..=10).
    #[arg(long, default_value_t = 10)]
    batch: usize,

    /// Logical payload size in bytes per message.
    #[arg(long, default_value_t = 1024)]
    size: usize,

    /// Total send calls in `drain` mode.
    #[arg(long, default_value_t = 2000)]
    calls: usize,

    /// Sustained run duration in seconds (`pipeline` and `send-only` modes).
    #[arg(long, default_value_t = 15)]
    duration_secs: u64,

    /// Disable AWS SDK automatic retries.
    #[arg(long, default_value_t = false)]
    no_retry: bool,

    /// Queue name prefix (must match broker `sqs.identities[].queue_prefix`).
    #[arg(long, default_value = "lake-rsbench-")]
    queue_prefix: String,

    /// Percentage of workers assigned to producers in `pipeline` mode (`1..=99`, default `50`).
    #[arg(long, default_value_t = 50)]
    producer_pct: usize,

    /// Skip per-message ID reconciliation tracking (saves memory at >1M messages).
    #[arg(long, default_value_t = false)]
    skip_id_set: bool,
}

#[derive(Clone)]
struct QueueTarget {
    client: Client,
    url: String,
}

struct LatencyTracker {
    hist: Mutex<Histogram<u64>>,
}

impl LatencyTracker {
    fn new() -> Self {
        let hist = Histogram::new_with_bounds(1, 60_000_000, 3).expect("valid histogram bounds");
        Self {
            hist: Mutex::new(hist),
        }
    }

    fn record(&self, elapsed: Duration) {
        let us = (elapsed.as_micros() as u64).clamp(1, 60_000_000);
        let _ = self.hist.lock().record(us);
    }

    fn summary(&self) -> String {
        let h = self.hist.lock();
        if h.is_empty() {
            return "n=0".to_string();
        }
        format!(
            "n={:>7} p50={:>6.2}ms p95={:>6.2}ms p99={:>6.2}ms max={:>6.2}ms",
            h.len(),
            h.value_at_quantile(0.50) as f64 / 1000.0,
            h.value_at_quantile(0.95) as f64 / 1000.0,
            h.value_at_quantile(0.99) as f64 / 1000.0,
            h.max() as f64 / 1000.0,
        )
    }
}

struct Stats {
    send_lat: LatencyTracker,
    recv_lat: LatencyTracker,
    del_lat: LatencyTracker,
    accepted: AtomicU64,
    delivered: AtomicU64,
    deleted: AtomicU64,
    send_errors: AtomicU64,
    recv_errors: AtomicU64,
    del_errors: AtomicU64,
    partial_batches: AtomicU64,
    track_ids: bool,
    accepted_ids: Mutex<HashSet<String>>,
    deleted_ids: Mutex<HashSet<String>>,
}

impl Stats {
    fn new(track_ids: bool) -> Self {
        Self {
            send_lat: LatencyTracker::new(),
            recv_lat: LatencyTracker::new(),
            del_lat: LatencyTracker::new(),
            accepted: AtomicU64::new(0),
            delivered: AtomicU64::new(0),
            deleted: AtomicU64::new(0),
            send_errors: AtomicU64::new(0),
            recv_errors: AtomicU64::new(0),
            del_errors: AtomicU64::new(0),
            partial_batches: AtomicU64::new(0),
            track_ids,
            accepted_ids: Mutex::new(HashSet::new()),
            deleted_ids: Mutex::new(HashSet::new()),
        }
    }

    fn record_accepted(&self, ids: impl IntoIterator<Item = String>, count: u64) {
        self.accepted.fetch_add(count, Ordering::Relaxed);
        if self.track_ids {
            self.accepted_ids.lock().extend(ids);
        }
    }

    fn record_deleted(&self, ids: impl IntoIterator<Item = String>, count: u64) {
        self.deleted.fetch_add(count, Ordering::Relaxed);
        if self.track_ids {
            self.deleted_ids.lock().extend(ids);
        }
    }
}

fn build_clients(args: &Args) -> Result<Vec<Client>, Box<dyn std::error::Error>> {
    let access_key = env::var(&args.access_key_env)
        .map_err(|_| format!("missing env var {}", args.access_key_env))?;
    let secret_key = env::var(&args.secret_key_env)
        .map_err(|_| format!("missing env var {}", args.secret_key_env))?;
    let creds = Credentials::new(access_key, secret_key, None, None, "sqs_cluster_bench");

    let mut http_builder = HttpClientBuilder::new().tls_provider(TlsProvider::Rustls(
        aws_smithy_http_client::tls::rustls_provider::CryptoMode::AwsLc,
    ));
    if let Some(ca_path) = &args.ca_bundle {
        let pem = fs::read(ca_path)?;
        let trust_store = TrustStore::empty().with_pem_certificate(pem);
        let tls_ctx = TlsContext::builder()
            .with_trust_store(trust_store)
            .build()?;
        http_builder = http_builder.tls_context(tls_ctx);
    }
    let http_client = http_builder.build_https();

    let retry = if args.no_retry {
        RetryConfig::disabled()
    } else {
        RetryConfig::standard()
    };

    let mut clients = Vec::with_capacity(args.endpoints.len());
    for endpoint in &args.endpoints {
        let conf = aws_sdk_sqs::Config::builder()
            .behavior_version(BehaviorVersion::latest())
            .region(Region::new(args.region.clone()))
            .endpoint_url(endpoint)
            .credentials_provider(creds.clone())
            .http_client(http_client.clone())
            .retry_config(retry.clone())
            .build();
        clients.push(Client::from_conf(conf));
    }
    Ok(clients)
}

async fn create_queues(
    clients: &[Client],
    count: usize,
    prefix: &str,
) -> Result<Vec<QueueTarget>, Box<dyn std::error::Error>> {
    let run_id = Uuid::new_v4().simple().to_string();
    let mut targets = Vec::with_capacity(count);
    // Create queues sequentially per endpoint so each broker's account directory root
    // does not contend during setup, while distinct endpoints create concurrently.
    let mut per_endpoint: Vec<Vec<(usize, String)>> = vec![Vec::new(); clients.len()];
    for i in 0..count {
        let slot = i % clients.len();
        let name = format!("{prefix}{}-{i:04}", &run_id[..8]);
        per_endpoint[slot].push((i, name));
    }

    let mut join = JoinSet::new();
    for (slot, names) in per_endpoint.into_iter().enumerate() {
        let client = clients[slot].clone();
        join.spawn(async move {
            let mut created = Vec::with_capacity(names.len());
            for (idx, name) in names {
                let res = client
                    .create_queue()
                    .queue_name(&name)
                    .send()
                    .await
                    .map_err(|e| format!("create_queue({name}) failed: {e:?}"))?;
                let url = res.queue_url().ok_or("missing QueueUrl")?.to_string();
                created.push((
                    idx,
                    QueueTarget {
                        client: client.clone(),
                        url,
                    },
                ));
            }
            Ok::<_, Box<dyn std::error::Error + Send + Sync>>(created)
        });
    }

    let mut indexed = Vec::with_capacity(count);
    while let Some(res) = join.join_next().await {
        indexed.extend(res?.map_err(|e| e.to_string())?);
    }
    indexed.sort_by_key(|(idx, _)| *idx);
    for (_, target) in indexed {
        targets.push(target);
    }
    Ok(targets)
}

async fn delete_queues(targets: &[QueueTarget], num_endpoints: usize) {
    let n = num_endpoints.max(1);
    let mut per_endpoint: Vec<Vec<QueueTarget>> = vec![Vec::new(); n];
    for (i, t) in targets.iter().enumerate() {
        per_endpoint[i % n].push(t.clone());
    }
    let mut join = JoinSet::new();
    for list in per_endpoint {
        join.spawn(async move {
            for target in list {
                let _ = target
                    .client
                    .delete_queue()
                    .queue_url(&target.url)
                    .send()
                    .await;
            }
        });
    }
    while join.join_next().await.is_some() {}
}

async fn send_once(target: &QueueTarget, batch: usize, body: &str, stats: &Stats) {
    let t0 = Instant::now();
    if batch == 1 {
        match target
            .client
            .send_message()
            .queue_url(&target.url)
            .message_body(body)
            .send()
            .await
        {
            Ok(out) => {
                stats.send_lat.record(t0.elapsed());
                let id = out.message_id().unwrap_or_default().to_string();
                stats.record_accepted(std::iter::once(id), 1);
            }
            Err(_) => {
                stats.send_lat.record(t0.elapsed());
                stats.send_errors.fetch_add(1, Ordering::Relaxed);
            }
        }
    } else {
        let mut entries = Vec::with_capacity(batch);
        for i in 0..batch {
            entries.push(
                SendMessageBatchRequestEntry::builder()
                    .id(i.to_string())
                    .message_body(body)
                    .build()
                    .expect("valid send batch entry"),
            );
        }
        match target
            .client
            .send_message_batch()
            .queue_url(&target.url)
            .set_entries(Some(entries))
            .send()
            .await
        {
            Ok(out) => {
                stats.send_lat.record(t0.elapsed());
                let ok = out.successful();
                if !out.failed().is_empty() || ok.len() != batch {
                    stats.partial_batches.fetch_add(1, Ordering::Relaxed);
                }
                let count = ok.len() as u64;
                if stats.track_ids {
                    let ids = ok
                        .iter()
                        .map(|m| m.message_id().to_string())
                        .collect::<Vec<_>>();
                    stats.record_accepted(ids, count);
                } else {
                    stats.accepted.fetch_add(count, Ordering::Relaxed);
                }
            }
            Err(_) => {
                stats.send_lat.record(t0.elapsed());
                stats.send_errors.fetch_add(1, Ordering::Relaxed);
            }
        }
    }
}

async fn recv_and_delete_once(target: &QueueTarget, batch: usize, stats: &Stats) -> usize {
    let t0 = Instant::now();
    let reply = target
        .client
        .receive_message()
        .queue_url(&target.url)
        .max_number_of_messages(batch as i32)
        .wait_time_seconds(0)
        .send()
        .await;
    let msgs = match reply {
        Ok(out) => {
            let msgs = out.messages;
            let n = msgs.as_ref().map_or(0, Vec::len);
            if n > 0 {
                stats.recv_lat.record(t0.elapsed());
                stats.delivered.fetch_add(n as u64, Ordering::Relaxed);
            }
            msgs.unwrap_or_default()
        }
        Err(_) => {
            stats.recv_lat.record(t0.elapsed());
            stats.recv_errors.fetch_add(1, Ordering::Relaxed);
            return 0;
        }
    };
    if msgs.is_empty() {
        return 0;
    }
    let count = msgs.len();
    let td = Instant::now();
    if count == 1 {
        let m = &msgs[0];
        let handle = m.receipt_handle().unwrap_or_default();
        match target
            .client
            .delete_message()
            .queue_url(&target.url)
            .receipt_handle(handle)
            .send()
            .await
        {
            Ok(_) => {
                stats.del_lat.record(td.elapsed());
                let id = m.message_id().unwrap_or_default().to_string();
                stats.record_deleted(std::iter::once(id), 1);
            }
            Err(_) => {
                stats.del_lat.record(td.elapsed());
                stats.del_errors.fetch_add(1, Ordering::Relaxed);
            }
        }
    } else {
        let mut entries = Vec::with_capacity(count);
        let mut id_by_slot = Vec::with_capacity(count);
        for (i, m) in msgs.iter().enumerate() {
            entries.push(
                DeleteMessageBatchRequestEntry::builder()
                    .id(i.to_string())
                    .receipt_handle(m.receipt_handle().unwrap_or_default())
                    .build()
                    .expect("valid delete batch entry"),
            );
            id_by_slot.push(m.message_id().unwrap_or_default().to_string());
        }
        match target
            .client
            .delete_message_batch()
            .queue_url(&target.url)
            .set_entries(Some(entries))
            .send()
            .await
        {
            Ok(out) => {
                stats.del_lat.record(td.elapsed());
                let ok = out.successful();
                if !out.failed().is_empty() || ok.len() != count {
                    stats.partial_batches.fetch_add(1, Ordering::Relaxed);
                }
                let ok_count = ok.len() as u64;
                if stats.track_ids {
                    let ids = ok
                        .iter()
                        .filter_map(|e| e.id().parse::<usize>().ok())
                        .filter_map(|i| id_by_slot.get(i).cloned())
                        .collect::<Vec<_>>();
                    stats.record_deleted(ids, ok_count);
                } else {
                    stats.deleted.fetch_add(ok_count, Ordering::Relaxed);
                }
            }
            Err(_) => {
                stats.del_lat.record(td.elapsed());
                stats.del_errors.fetch_add(1, Ordering::Relaxed);
            }
        }
    }
    count
}

async fn drain_all(
    targets: Arc<Vec<QueueTarget>>,
    workers: usize,
    batch: usize,
    stats: Arc<Stats>,
) {
    let cursor = Arc::new(AtomicU64::new(0));
    let mut join = JoinSet::new();
    for _ in 0..workers.max(1) {
        let targets = Arc::clone(&targets);
        let stats = Arc::clone(&stats);
        let cursor = Arc::clone(&cursor);
        join.spawn(async move {
            let mut empty_streak = 0usize;
            let limit = targets.len() * 2;
            while stats.deleted.load(Ordering::Relaxed) < stats.accepted.load(Ordering::Relaxed) {
                let idx = cursor.fetch_add(1, Ordering::Relaxed) as usize % targets.len();
                let got = recv_and_delete_once(&targets[idx], batch, &stats).await;
                if got == 0 {
                    empty_streak += 1;
                    if empty_streak >= limit {
                        tokio::time::sleep(Duration::from_millis(5)).await;
                        if empty_streak >= limit * 10 {
                            break;
                        }
                    }
                } else {
                    empty_streak = 0;
                }
            }
        });
    }
    while join.join_next().await.is_some() {}
}

#[tokio::main(flavor = "multi_thread")]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let args = Args::parse();
    assert!((1..=10).contains(&args.batch), "--batch must be 1..=10");
    assert!(args.queues >= 1, "--queues must be >= 1");
    assert!(args.workers >= 1, "--workers must be >= 1");

    let clients = build_clients(&args)?;
    let t_setup = Instant::now();
    let targets = Arc::new(create_queues(&clients, args.queues, &args.queue_prefix).await?);
    let setup_s = t_setup.elapsed().as_secs_f64();

    let body = Arc::new("x".repeat(args.size));
    let stats = Arc::new(Stats::new(!args.skip_id_set));
    let t_work = Instant::now();

    match args.mode {
        Mode::Drain => {
            let next_call = Arc::new(AtomicU64::new(0));
            let total_calls = args.calls as u64;
            let mut join = JoinSet::new();
            for _ in 0..args.workers {
                let targets = Arc::clone(&targets);
                let stats = Arc::clone(&stats);
                let body = Arc::clone(&body);
                let next_call = Arc::clone(&next_call);
                let batch = args.batch;
                join.spawn(async move {
                    loop {
                        let i = next_call.fetch_add(1, Ordering::Relaxed);
                        if i >= total_calls {
                            break;
                        }
                        let target = &targets[(i as usize) % targets.len()];
                        send_once(target, batch, &body, &stats).await;
                    }
                });
            }
            while join.join_next().await.is_some() {}
            drain_all(
                Arc::clone(&targets),
                args.workers,
                args.batch,
                Arc::clone(&stats),
            )
            .await;
        }
        Mode::Pipeline => {
            let stop = Arc::new(AtomicBool::new(false));
            let pct = args.producer_pct.clamp(1, 99);
            let producers = if args.workers <= 1 {
                1
            } else {
                ((args.workers * pct) / 100).clamp(1, args.workers - 1)
            };
            let consumers = (args.workers - producers).max(1);
            let prod_cursor = Arc::new(AtomicU64::new(0));
            let cons_cursor = Arc::new(AtomicU64::new(0));
            let mut join = JoinSet::new();

            for _ in 0..producers {
                let targets = Arc::clone(&targets);
                let stats = Arc::clone(&stats);
                let body = Arc::clone(&body);
                let stop = Arc::clone(&stop);
                let cursor = Arc::clone(&prod_cursor);
                let batch = args.batch;
                join.spawn(async move {
                    while !stop.load(Ordering::Relaxed) {
                        let idx = cursor.fetch_add(1, Ordering::Relaxed) as usize % targets.len();
                        send_once(&targets[idx], batch, &body, &stats).await;
                    }
                });
            }
            for _ in 0..consumers {
                let targets = Arc::clone(&targets);
                let stats = Arc::clone(&stats);
                let stop = Arc::clone(&stop);
                let cursor = Arc::clone(&cons_cursor);
                let batch = args.batch;
                join.spawn(async move {
                    while !stop.load(Ordering::Relaxed) {
                        let idx = cursor.fetch_add(1, Ordering::Relaxed) as usize % targets.len();
                        let got = recv_and_delete_once(&targets[idx], batch, &stats).await;
                        if got == 0 {
                            tokio::task::yield_now().await;
                        }
                    }
                });
            }

            tokio::time::sleep(Duration::from_secs(args.duration_secs)).await;
            stop.store(true, Ordering::Relaxed);
            while join.join_next().await.is_some() {}
            drain_all(
                Arc::clone(&targets),
                args.workers,
                args.batch,
                Arc::clone(&stats),
            )
            .await;
        }
        Mode::SendOnly => {
            let stop = Arc::new(AtomicBool::new(false));
            let cursor = Arc::new(AtomicU64::new(0));
            let mut join = JoinSet::new();
            for _ in 0..args.workers {
                let targets = Arc::clone(&targets);
                let stats = Arc::clone(&stats);
                let body = Arc::clone(&body);
                let stop = Arc::clone(&stop);
                let cursor = Arc::clone(&cursor);
                let batch = args.batch;
                join.spawn(async move {
                    while !stop.load(Ordering::Relaxed) {
                        let idx = cursor.fetch_add(1, Ordering::Relaxed) as usize % targets.len();
                        send_once(&targets[idx], batch, &body, &stats).await;
                    }
                });
            }
            tokio::time::sleep(Duration::from_secs(args.duration_secs)).await;
            stop.store(true, Ordering::Relaxed);
            while join.join_next().await.is_some() {}
        }
    }

    let elapsed_s = t_work.elapsed().as_secs_f64();
    let accepted = stats.accepted.load(Ordering::Relaxed);
    let delivered = stats.delivered.load(Ordering::Relaxed);
    let deleted = stats.deleted.load(Ordering::Relaxed);
    let send_err = stats.send_errors.load(Ordering::Relaxed);
    let recv_err = stats.recv_errors.load(Ordering::Relaxed);
    let del_err = stats.del_errors.load(Ordering::Relaxed);
    let partial = stats.partial_batches.load(Ordering::Relaxed);

    let completed = match args.mode {
        Mode::SendOnly => accepted,
        Mode::Drain | Mode::Pipeline => deleted,
    };
    let msg_per_sec = completed as f64 / elapsed_s;
    let logical_mib_per_sec = (completed as f64 * args.size as f64) / (1024.0 * 1024.0) / elapsed_s;
    let unreconciled = match args.mode {
        Mode::SendOnly => 0,
        Mode::Drain | Mode::Pipeline => {
            if stats.track_ids {
                let acc = stats.accepted_ids.lock();
                let del = stats.deleted_ids.lock();
                acc.symmetric_difference(&del).count() as u64
            } else {
                accepted.abs_diff(deleted)
            }
        }
    };

    println!(
        "SQS-RUST-BENCH mode={:?} endpoints={} queues={} workers={} batch={} size={}B | \
         setup={:.2}s work={:.2}s | acc={} deliv={} del={} unrec={} err=(s:{},r:{},d:{},p:{}) | \
         throughput={:.1} msg/s ({:.2} MiB/s)",
        args.mode,
        args.endpoints.len(),
        args.queues,
        args.workers,
        args.batch,
        args.size,
        setup_s,
        elapsed_s,
        accepted,
        delivered,
        deleted,
        unreconciled,
        send_err,
        recv_err,
        del_err,
        partial,
        msg_per_sec,
        logical_mib_per_sec,
    );
    println!("  send: {}", stats.send_lat.summary());
    if !matches!(args.mode, Mode::SendOnly) {
        println!("  recv: {}", stats.recv_lat.summary());
        println!("  del : {}", stats.del_lat.summary());
    }

    delete_queues(&targets, clients.len()).await;

    if send_err > 0 || recv_err > 0 || del_err > 0 || partial > 0 || unreconciled > 0 {
        std::process::exit(1);
    }
    Ok(())
}
