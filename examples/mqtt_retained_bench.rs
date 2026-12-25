//! Distributed MQTT retained message benchmark harness.
//!
//! Spins up an isolated 2-broker cluster (StreamManager + 2 JournalS3 ExtentNodes +
//! single-voter Raft PartitionManager + 3 ranges across 2 brokers) and measures:
//! - Local vs remote MQTT QoS 1 retained PUBLISH -> PUBACK latency (p50/p95/p99/p99.9, ops/s)
//! - Separated PartitionServer `await_durable` latency vs client-visible MQTT latency
//! - Exact vs wildcard (`factory/#`, `factory/+/temp`) retained SUBSCRIBE latency
//! - Replace/delete churn, hot single-topic contention, and 64 KiB / 128 KiB payloads
//! - Warm route PM refresh count (must be 0) and idle-shard L0 flush count (must be 0)
//!
//! Run with:
//!   `cargo run --release --locked --example mqtt_retained_bench`

use std::net::SocketAddr;
use std::sync::Arc;
use std::time::{Duration, Instant};

use broker_core::BrokerContext;
use broker_core::config::{BoundBrokerPorts, BrokerConfig};
use broker_core::partition::PartitionConfig;
use broker_kv::Managers;
use bytes::Bytes;
use common::config::{
    ExtentNodeConfig, MetadataBackendKind, ObjectStorageConfig, PartitionManagerConfig, RaftConfig,
    RaftPeerConfig, StreamManagerConfig,
};
use common::types::StorageClass;
use extent_node::ExtentNode;
use hdrhistogram::Histogram;
use partition_api::{
    PartitionId, PartitionKey, RangePartition, TableId,
    control::{Change, Command, PartitionSpec, Server},
};
use partition_manager::PartitionManager;
use partition_server::{HostConfig, HostedRange, OpenMode};
use protocol_mqtt::MqttServer;
use protocol_mqtt::codec::{
    ConnectPacket, MqttFrameReader, Packet, ProtocolVersion, PublishPacket, PublishProperties, QoS,
    SubscribeFilter, SubscribePacket, write_packet,
};
use protocol_mqtt::retained::NS_NORMAL;
use stream_manager::StreamManager;
use stream_manager::metadata::MetadataStore;
use tempfile::TempDir;
use tokio::net::{TcpListener, TcpStream};
use uuid::Uuid;

const BENCH_CLUSTER_ID: &str = "mqtt-retained-bench";
const BENCH_PS_KEY_ENV: &str = "LAKE_MQTT_BENCH_PS_KEY";

struct RawBenchClient {
    stream: TcpStream,
    reader: MqttFrameReader,
}

impl RawBenchClient {
    async fn connect(addr: SocketAddr, client_id: &str) -> Self {
        let stream = TcpStream::connect(addr).await.unwrap();
        stream.set_nodelay(true).unwrap();
        let mut cli = Self {
            stream,
            reader: MqttFrameReader::new(16 * 1024 * 1024),
        };
        cli.send(&Packet::Connect(ConnectPacket {
            version: ProtocolVersion::V5,
            client_id: client_id.into(),
            clean_start: true,
            keep_alive: 60,
            ..Default::default()
        }))
        .await;
        assert!(matches!(cli.recv().await, Packet::ConnAck(_)));
        cli
    }

    async fn send(&mut self, pkt: &Packet) {
        write_packet(&mut self.stream, ProtocolVersion::V5, pkt)
            .await
            .unwrap();
    }

    async fn recv(&mut self) -> Packet {
        loop {
            if let Some(pkt) = self.reader.try_decode(Some(ProtocolVersion::V5)).unwrap() {
                return pkt;
            }
            let n = self.reader.read_more(&mut self.stream).await.unwrap();
            assert!(n > 0, "unexpected EOF from MQTT broker");
        }
    }

    async fn pub_retained(&mut self, pid: u16, topic: &str, payload: Bytes) -> bool {
        self.send(&Packet::Publish(PublishPacket {
            dup: false,
            qos: QoS::AtLeastOnce,
            retain: true,
            topic: topic.into(),
            packet_id: Some(pid),
            payload,
            properties: PublishProperties::default(),
        }))
        .await;
        matches!(self.recv().await, Packet::PubAck(a) if a.reason_code < 0x80)
    }

    async fn sub_retained(&mut self, pid: u16, filter: &str, expected_count: usize) -> bool {
        self.send(&Packet::Subscribe(SubscribePacket {
            packet_id: pid,
            subscription_identifier: None,
            filters: vec![SubscribeFilter {
                filter: filter.into(),
                max_qos: QoS::AtMostOnce,
                no_local: false,
                retain_as_published: false,
                retain_handling: 0,
            }],
        }))
        .await;
        let ok = matches!(self.recv().await, Packet::SubAck(sa) if sa.reason_codes.iter().all(|&c| c < 0x80));
        if !ok {
            return false;
        }
        for _ in 0..expected_count {
            match self.recv().await {
                Packet::Publish(p) if p.retain => {}
                other => panic!("expected retained PUBLISH for {filter}, got {other:?}"),
            }
        }
        true
    }
}

fn print_row(name: &str, ops: usize, errors: usize, elapsed: Duration, hist: &Histogram<u64>) {
    let ops_sec = ops as f64 / elapsed.as_secs_f64();
    let err_pct = if ops == 0 {
        0.0
    } else {
        (errors as f64 / ops as f64) * 100.0
    };
    println!(
        "| {name:<28} | {ops:>5} | {ops_sec:>8.1} | {:>7.3} | {:>7.3} | {:>7.3} | {:>7.3} | {err_pct:>5.2}% |",
        hist.value_at_quantile(0.50) as f64 / 1000.0,
        hist.value_at_quantile(0.95) as f64 / 1000.0,
        hist.value_at_quantile(0.99) as f64 / 1000.0,
        hist.value_at_quantile(0.999) as f64 / 1000.0,
    );
}

#[tokio::main(worker_threads = 6)]
async fn main() {
    let key = format!("{}{}", Uuid::new_v4().simple(), Uuid::new_v4().simple());
    // SAFETY: set once at process startup before spawning background tasks.
    unsafe {
        std::env::set_var(BENCH_PS_KEY_ENV, key);
    }

    let tmp = TempDir::new().unwrap();
    let extents_dir = tmp.path().join("extents");
    let kv_dir = tmp.path().join("kv");
    std::fs::create_dir_all(&extents_dir).unwrap();
    std::fs::create_dir_all(&kv_dir).unwrap();

    // Clean disposable broker schema in MySQL before starting SM + brokers.
    let sm_cfg = StreamManagerConfig {
        bind_ip: "127.0.0.1".into(),
        port: 0,
        health_port: 0,
        controller_interval_ms: 500,
        leadership_lease_duration_secs: 5,
        ..Default::default()
    };
    let mysql_url = sm_cfg.mysql_url();
    {
        let pool = sqlx::mysql::MySqlPoolOptions::new()
            .max_connections(1)
            .connect(&mysql_url)
            .await
            .expect("connect MySQL");
        for table in [
            "broker_mqtt_share_cursor",
            "broker_mqtt_will_work",
            "broker_mqtt_qos2_in",
            "broker_mqtt_inflight",
            "broker_mqtt_filter_floor",
            "broker_mqtt_cursor",
            "broker_mqtt_subscription",
            "broker_mqtt_session",
            "broker_shared_sub_route",
            "broker_sub_route",
            "broker_atg_stream",
            "broker_atg_branch",
            "broker_atg_node",
            "broker_producer_id_block",
            "broker_committed_offset",
            "broker_group_member",
            "broker_consumer_group",
            "broker_binding",
            "broker_partition",
            "broker_topic",
            "broker_incarnation_death",
            "broker_node",
            "broker_schema_history",
            "stream_replica",
            "epoch_transition_event",
            "epoch_transition",
            "extent",
            "stream_sequence",
            "stream",
            "node_metrics",
            "stream_manager_leadership",
            "node",
            "refinery_schema_history",
        ] {
            sqlx::query(sqlx::AssertSqlSafe(format!("DROP TABLE IF EXISTS {table}")))
                .execute(&pool)
                .await
                .unwrap();
        }
        pool.close().await;
    }
    let meta = MetadataStore::connect(&mysql_url).await.unwrap();
    meta.migrate().await.unwrap();

    let sm = StreamManager::start(sm_cfg).await;
    let sm_addr = sm.addr().to_string();
    while !matches!(meta.get_leader().await, Ok(Some(_))) {
        tokio::time::sleep(Duration::from_millis(50)).await;
    }

    let extents_url = url::Url::from_directory_path(&extents_dir)
        .unwrap()
        .to_string();
    let mut ens = Vec::new();
    for idx in 1..=2 {
        ens.push(
            ExtentNode::start(ExtentNodeConfig {
                node_id: format!("en-m5-bench-{idx}"),
                bind_ip: "127.0.0.1".into(),
                port: 0,
                metrics_port: 0,
                stream_manager_addrs: vec![sm_addr.clone()],
                heartbeat_interval_ms: 1_000,
                flush_interval_secs: 600,
                object_storage: ObjectStorageConfig {
                    object_store_url: extents_url.clone(),
                    s3_namespace: "m5-bench".into(),
                    ..Default::default()
                },
                journal_path: tmp
                    .path()
                    .join(format!("journal-{idx}"))
                    .to_string_lossy()
                    .into_owned(),
                journal_size_bytes: 64 * 1024 * 1024,
                journal_io_depth: 16,
                journal_direct_io: false,
                ..Default::default()
            })
            .await,
        );
    }
    while meta.get_alive_nodes().await.map(|n| n.len()).unwrap_or(0) < 2 {
        tokio::time::sleep(Duration::from_millis(50)).await;
    }

    let pm_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let pm_addr = pm_listener.local_addr().unwrap().to_string();
    let pm = Arc::new(
        PartitionManager::start(PartitionManagerConfig {
            listen: pm_addr.clone(),
            cluster: BENCH_CLUSTER_ID.into(),
            metadata_backend: MetadataBackendKind::Raft,
            raft_bootstrap: true,
            raft: RaftConfig {
                raft_node_id: 1,
                raft_data_dir: tmp.path().join("pm").to_string_lossy().into_owned(),
                raft_peers: vec![RaftPeerConfig {
                    node_id: 1,
                    raft_addr: "127.0.0.1:0".into(),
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

    let pm_exec = |change: Change| {
        let pm = pm.clone();
        async move {
            let v = pm.view().await.unwrap();
            let res = pm
                .execute(Command {
                    term: v.term,
                    request: Uuid::new_v4(),
                    expected_revision: v.catalog.map.revision,
                    change,
                })
                .await
                .unwrap();
            assert!(res.is_ok(), "PM command failed: {res:?}");
        }
    };

    let spec = |id: u64, lower: Option<PartitionKey>, upper: Option<PartitionKey>| {
        let dir = kv_dir.join(format!("range-{id}"));
        std::fs::create_dir_all(&dir).unwrap();
        PartitionSpec {
            range: RangePartition {
                id: PartitionId(id),
                table: TableId(1),
                lower,
                upper,
            },
            generation: Uuid::new_v4(),
            binding: url::Url::from_directory_path(&dir).unwrap().to_string(),
            managed_failover: true,
        }
    };
    // Range 1 (B1): -inf .. "factory/"
    // Range 2 (B2): "factory/" .. "idle/"
    // Range 3 (B1): "idle/" .. +inf  (kept idle for idle-shard verification)
    pm_exec(Change::Bootstrap {
        table: TableId(1),
        partitions: vec![
            spec(1, None, Some(PartitionKey::new(NS_NORMAL, "factory/"))),
            spec(
                2,
                Some(PartitionKey::new(NS_NORMAL, "factory/")),
                Some(PartitionKey::new(NS_NORMAL, "idle/")),
            ),
            spec(3, Some(PartitionKey::new(NS_NORMAL, "idle/")), None),
        ],
    })
    .await;

    let mut servers = Vec::with_capacity(2);
    let mut ps_listeners = Vec::with_capacity(2);
    for id in [1u64, 2u64] {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let endpoint = listener.local_addr().unwrap().to_string();
        servers.push(Server {
            id,
            incarnation: Uuid::new_v4(),
            endpoint,
        });
        ps_listeners.push(listener);
    }
    for s in &servers {
        pm_exec(Change::Register(s.clone())).await;
    }
    for (pid, s_idx) in [(1, 0), (2, 1), (3, 0)] {
        pm_exec(Change::Assign {
            partition: PartitionId(pid),
            expected_epoch: 0,
            server_id: servers[s_idx].id,
            incarnation: servers[s_idx].incarnation,
        })
        .await;
    }

    let mut nodes = Vec::new();
    for (idx, (srv, ps_listener)) in servers.iter().zip(ps_listeners).enumerate() {
        let mqtt_l = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let mqtt_port = mqtt_l.local_addr().unwrap().port();
        let hosted = if idx == 0 {
            vec![
                HostedRange {
                    id: 1,
                    mode: OpenMode::Create,
                },
                HostedRange {
                    id: 3,
                    mode: OpenMode::Create,
                },
            ]
        } else {
            vec![HostedRange {
                id: 2,
                mode: OpenMode::Create,
            }]
        };
        let ctx = BrokerContext::start_with_options(
            BrokerConfig {
                broker_id: (idx + 1) as i32,
                cluster_id: BENCH_CLUSTER_ID.into(),
                bind_ip: "127.0.0.1".into(),
                advertise_host: Some("127.0.0.1".into()),
                kafka_port: 0,
                mqtt_port,
                health_port: 0,
                stream_manager_addrs: vec![sm_addr.clone()],
                default_replication_factor: 2,
                default_storage_class: StorageClass::Memory.as_u8(),
                partition: Some(PartitionConfig {
                    managers: Managers {
                        cluster: BENCH_CLUSTER_ID.into(),
                        endpoints: vec![pm_addr.clone()],
                    },
                    rpc_key_env: BENCH_PS_KEY_ENV.into(),
                    timeout_ms: 5_000,
                    host: Some(HostConfig {
                        server: srv.clone(),
                        listen: srv.endpoint.clone(),
                        partitions: hosted,
                        replication_factor: 2,
                        max_in_flight: 1,
                        keepalive_ms: 5_000,
                        concurrency: 16,
                        l0_flush_interval_secs: 300,
                        storage_class: Default::default(),
                        failure_domain: String::new(),
                        capacity_ranges: 0,
                    }),
                }),
                ..Default::default()
            },
            BoundBrokerPorts {
                kafka_port: 0,
                mqtt_port,
                mesh_port: 0,
            },
            broker_core::BrokerStartOptions {
                security: None,
                ps_listener: Some(ps_listener),
            },
        )
        .await
        .unwrap();
        let mqtt = MqttServer::start_with_context(mqtt_l, ctx.clone())
            .await
            .unwrap();
        nodes.push((ctx, mqtt));
    }

    let b1_addr = nodes[0].1.addr();
    let b2_addr = nodes[1].1.addr();

    // Warm up routes and ATG streams so steady-state numbers reflect warm routing.
    let mut c1 = RawBenchClient::connect(b1_addr, "bench-b1").await;
    let mut c2 = RawBenchClient::connect(b2_addr, "bench-b2").await;
    assert!(
        c1.pub_retained(1, "alpha/warm", Bytes::from_static(b"w"))
            .await
    );
    assert!(
        c1.pub_retained(2, "factory/warm", Bytes::from_static(b"w"))
            .await
    );
    assert!(
        c2.pub_retained(3, "alpha/warm", Bytes::from_static(b"w"))
            .await
    );

    let pm_refreshes_start = nodes[0]
        .0
        .kv
        .as_ref()
        .unwrap()
        .router_metrics()
        .unwrap()
        .pm_map_refreshes_total
        + nodes[1]
            .0
            .kv
            .as_ref()
            .unwrap()
            .router_metrics()
            .unwrap()
            .pm_map_refreshes_total;

    println!(
        "\n=== Distributed MQTT Retained Benchmark (RF2 JournalS3 WAL, 2 Brokers, 3 Ranges) ==="
    );
    println!(
        "| {:<28} | {:>5} | {:>8} | {:>7} | {:>7} | {:>7} | {:>7} | {:>6} |",
        "Workload", "Ops", "ops/s", "p50 ms", "p95 ms", "p99 ms", "p99.9ms", "Err%"
    );
    println!("|---|---:|---:|---:|---:|---:|---:|---:|");

    let payload_1k = Bytes::from(vec![b'a'; 1024]);
    let payload_64k = Bytes::from(vec![b'b'; 64 * 1024]);
    let payload_128k = Bytes::from(vec![b'c'; 128 * 1024]);

    // 1. Local retained QoS 1 PUBLISH (B1 -> Range 1 on B1)
    {
        let mut h = Histogram::<u64>::new(3).unwrap();
        let mut errs = 0usize;
        let t0 = Instant::now();
        for i in 0..300u16 {
            let s = Instant::now();
            if !c1
                .pub_retained(10 + i, &format!("alpha/k-{}", i % 32), payload_1k.clone())
                .await
            {
                errs += 1;
            }
            let _ = h.record(s.elapsed().as_micros() as u64);
        }
        print_row("local QoS1 put (1 KiB)", 300, errs, t0.elapsed(), &h);
    }

    // 2. Remote retained QoS 1 PUBLISH (B1 -> Range 2 on B2)
    {
        let mut h = Histogram::<u64>::new(3).unwrap();
        let mut errs = 0usize;
        let t0 = Instant::now();
        for i in 0..300u16 {
            let s = Instant::now();
            if !c1
                .pub_retained(
                    400 + i,
                    &format!("factory/{}/temp", i % 32),
                    payload_1k.clone(),
                )
                .await
            {
                errs += 1;
            }
            let _ = h.record(s.elapsed().as_micros() as u64);
        }
        print_row("remote QoS1 put (1 KiB)", 300, errs, t0.elapsed(), &h);
    }

    // 3. Exact retained SUBSCRIBE (local vs remote)
    for (label, addr, topic) in [
        ("exact SUB local (1 KiB)", b1_addr, "alpha/k-0"),
        ("exact SUB remote (1 KiB)", b1_addr, "factory/0/temp"),
    ] {
        let mut sub = RawBenchClient::connect(addr, &format!("sub-{label}")).await;
        let mut h = Histogram::<u64>::new(3).unwrap();
        let mut errs = 0usize;
        let t0 = Instant::now();
        for i in 0..200u16 {
            let s = Instant::now();
            if !sub.sub_retained(1 + i, topic, 1).await {
                errs += 1;
            }
            let _ = h.record(s.elapsed().as_micros() as u64);
        }
        print_row(label, 200, errs, t0.elapsed(), &h);
    }

    // 4. Wildcard retained SUBSCRIBE (`factory/+/temp` = 32 topics; `factory/#` = parent + 33 topics)
    assert!(c1.pub_retained(900, "factory", payload_1k.clone()).await);
    for (label, filter, count) in [
        ("wildcard SUB factory/+/temp", "factory/+/temp", 32usize),
        ("wildcard SUB factory/#", "factory/#", 34usize),
    ] {
        let mut sub = RawBenchClient::connect(b1_addr, &format!("wsub-{count}")).await;
        let mut h = Histogram::<u64>::new(3).unwrap();
        let mut errs = 0usize;
        let t0 = Instant::now();
        for i in 0..50u16 {
            let s = Instant::now();
            if !sub.sub_retained(1 + i, filter, count).await {
                errs += 1;
            }
            let _ = h.record(s.elapsed().as_micros() as u64);
        }
        print_row(label, 50, errs, t0.elapsed(), &h);
    }

    // 5. Replace + delete churn (100 cycles = 200 ops)
    {
        let mut h = Histogram::<u64>::new(3).unwrap();
        let mut errs = 0usize;
        let t0 = Instant::now();
        for i in 0..100u16 {
            let topic = format!("factory/churn-{}", i % 8);
            let s1 = Instant::now();
            if !c2
                .pub_retained(1000 + i * 2, &topic, payload_1k.clone())
                .await
            {
                errs += 1;
            }
            let _ = h.record(s1.elapsed().as_micros() as u64);
            let s2 = Instant::now();
            if !c2.pub_retained(1001 + i * 2, &topic, Bytes::new()).await {
                errs += 1;
            }
            let _ = h.record(s2.elapsed().as_micros() as u64);
        }
        print_row("churn put+delete (1 KiB)", 200, errs, t0.elapsed(), &h);
    }

    // 6. Hot single-topic contention (4 concurrent clients across both brokers)
    {
        let t0 = Instant::now();
        let mut tasks = Vec::new();
        for w in 0..4usize {
            let addr = if w % 2 == 0 { b1_addr } else { b2_addr };
            let payload = payload_1k.clone();
            tasks.push(tokio::spawn(async move {
                let mut cli = RawBenchClient::connect(addr, &format!("hot-{w}")).await;
                let mut lats = Vec::with_capacity(75);
                let mut errs = 0usize;
                for i in 0..75u16 {
                    let s = Instant::now();
                    if !cli
                        .pub_retained(1 + i, "factory/hot", payload.clone())
                        .await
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
        print_row("hot topic 4-way (1 KiB)", 300, errs, t0.elapsed(), &h);
    }

    // 7. Larger inline payloads: 64 KiB and 128 KiB (AWS IoT Core ceiling)
    for (label, payload) in [
        ("remote QoS1 put (64 KiB)", payload_64k),
        ("remote QoS1 put (128 KiB)", payload_128k),
    ] {
        let mut h = Histogram::<u64>::new(3).unwrap();
        let mut errs = 0usize;
        let t0 = Instant::now();
        for i in 0..50u16 {
            let s = Instant::now();
            if !c1
                .pub_retained(2000 + i, &format!("factory/big-{}", i % 4), payload.clone())
                .await
            {
                errs += 1;
            }
            let _ = h.record(s.elapsed().as_micros() as u64);
        }
        print_row(label, 50, errs, t0.elapsed(), &h);
    }

    let pm_refreshes_end = nodes[0]
        .0
        .kv
        .as_ref()
        .unwrap()
        .router_metrics()
        .unwrap()
        .pm_map_refreshes_total
        + nodes[1]
            .0
            .kv
            .as_ref()
            .unwrap()
            .router_metrics()
            .unwrap()
            .pm_map_refreshes_total;

    println!("\n=== Separated PartitionServer `await_durable` & Shard Summary ===");
    for (idx, (ctx, _)) in nodes.iter().enumerate() {
        let ps = ctx.partition_server_metrics().unwrap();
        for sh in &ps.shards {
            let avg_ms = if sh.await_durable_count == 0 {
                0.0
            } else {
                (sh.await_durable_us_total as f64 / sh.await_durable_count as f64) / 1000.0
            };
            println!(
                "Broker {} Range {}: writes={} reads={} scans={} await_durable_avg={:.3}ms await_durable_max={:.3}ms l0_flushes={} rev={}",
                idx + 1,
                sh.partition_id,
                sh.writes_total,
                sh.reads_total,
                sh.scans_total,
                avg_ms,
                sh.await_durable_max_us as f64 / 1000.0,
                sh.l0_flushes_total,
                sh.current_revision,
            );
        }
    }
    println!(
        "Warm-phase PM map refreshes: {} (expected 0)",
        pm_refreshes_end - pm_refreshes_start
    );

    for (ctx, mqtt) in nodes {
        mqtt.stop().await;
        ctx.stop().await;
    }
    pm_task.abort();
    let _ = pm.stop().await;
    for en in ens {
        en.stop().await;
    }
    sm.stop().await;
}
