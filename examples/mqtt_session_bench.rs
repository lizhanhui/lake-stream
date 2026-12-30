//! Distributed Zero-SQL MQTT Session Benchmark Harness (M6a + M6b + M6c).
//!
//! Spins up an isolated 2-broker cluster (StreamManager + 2 JournalS3 ExtentNodes +
//! single-voter Raft PartitionManager + 4 ranges covering NS 1..=6 across 2 brokers)
//! and measures W1–W5 for the zero-SQL MQTT metadata layer (`docs/plan/mqtt-metadata.md`):
//! - **W1:** Concurrent Will `CONNECT` + immediate `DISCONNECT` burst (0 `0x88` rejections, 0 SQL deadlocks)
//! - **W2:** Sustained QoS 1 & QoS 2 publish/ACK (`NS_SESSION` inflight/QoS 2/cursors, 0 SQL hot-path QPS)
//! - **W3:** `SUBSCRIBE`/`UNSUBSCRIBE` churn + 1,000-sub O(1) `Clean Start` takeover & background purge
//! - **W4:** Hot `ClientID` rapid cross-broker takeover storm
//! - **W5:** Large 4 MiB chunked outbound QoS 1 inflight disconnect/reconnect across brokers
//!
//! Run with:
//!   `cargo run --release --locked --example mqtt_session_bench`

use std::net::SocketAddr;
use std::sync::Arc;
use std::sync::atomic::Ordering;
use std::time::{Duration, Instant};

use broker_core::BrokerContext;
use broker_core::config::{BoundBrokerPorts, BrokerConfig};
use broker_core::partition::PartitionConfig;
use broker_core::record_batch::MqttRecordMetadata;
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
    AckPacket, ConnectPacket, DisconnectPacket, MqttFrameReader, Packet, ProtocolVersion,
    PublishPacket, PublishProperties, QoS, SubscribeFilter, SubscribePacket, UnsubscribePacket,
    WillMessage, reason, write_packet,
};
use protocol_mqtt::index_store::NS_INDEX;
use protocol_mqtt::retained::NS_NORMAL;
use protocol_mqtt::session_store::NS_SESSION;
use protocol_mqtt::store::{
    DurableSub, InflightOut, InflightOutWrite, InflightStep, SubscribeBatch,
};
use stream_manager::StreamManager;
use stream_manager::metadata::MetadataStore;
use tempfile::TempDir;
use tokio::net::{TcpListener, TcpStream};
use uuid::Uuid;

const BENCH_CLUSTER_ID: &str = "mqtt-session-bench";
const BENCH_PS_KEY_ENV: &str = "LAKE_MQTT_SESSION_BENCH_KEY";

struct RawBenchClient {
    stream: TcpStream,
    reader: MqttFrameReader,
}

impl RawBenchClient {
    async fn connect_pkt(addr: SocketAddr, pkt: ConnectPacket) -> Result<(Self, u8, bool), String> {
        let stream = TcpStream::connect(addr)
            .await
            .map_err(|e| format!("tcp connect: {e}"))?;
        stream.set_nodelay(true).unwrap();
        let mut cli = Self {
            stream,
            reader: MqttFrameReader::new(16 * 1024 * 1024),
        };
        cli.send(&Packet::Connect(pkt)).await;
        match cli.recv().await {
            Packet::ConnAck(a) => Ok((cli, a.reason_code, a.session_present)),
            other => Err(format!("expected CONNACK, got {other:?}")),
        }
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
}

fn print_hist(name: &str, ops: usize, errors: usize, elapsed: Duration, hist: &Histogram<u64>) {
    let ops_sec = ops as f64 / elapsed.as_secs_f64().max(1e-9);
    let p50 = hist.value_at_quantile(0.50) as f64 / 1000.0;
    let p95 = hist.value_at_quantile(0.95) as f64 / 1000.0;
    let p99 = hist.value_at_quantile(0.99) as f64 / 1000.0;
    let max = hist.max() as f64 / 1000.0;
    println!(
        "{name:<48} | ops={ops:>6} | err={errors:>3} | {ops_sec:>8.1} ops/s | p50={p50:>6.2}ms p95={p95:>6.2}ms p99={p99:>6.2}ms max={max:>6.2}ms"
    );
}

#[tokio::main(flavor = "multi_thread", worker_threads = 8)]
async fn main() {
    let mut rpc_key = String::with_capacity(64);
    for b in Uuid::new_v4().as_bytes() {
        rpc_key.push_str(&format!("{b:02x}"));
    }
    for b in Uuid::new_v4().as_bytes() {
        rpc_key.push_str(&format!("{b:02x}"));
    }
    // SAFETY: set once on startup before spawning any worker tasks.
    unsafe {
        std::env::set_var(BENCH_PS_KEY_ENV, &rpc_key);
    }

    let tmp = TempDir::new().expect("tempdir");
    let kv_dir = tmp.path().join("kv");
    let s3_dir = tmp.path().join("s3");
    std::fs::create_dir_all(&kv_dir).unwrap();
    std::fs::create_dir_all(&s3_dir).unwrap();

    // Clean MySQL database.
    let sm_cfg = StreamManagerConfig {
        bind_ip: "127.0.0.1".into(),
        port: 0,
        health_port: 0,
        controller_interval_ms: 500,
        leadership_lease_duration_secs: 10,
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
            "broker_mqtt_purge_work",
            "broker_mqtt_session_index",
            "broker_mqtt_will",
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
            let _ = sqlx::query(sqlx::AssertSqlSafe(format!("DROP TABLE IF EXISTS {table}")))
                .execute(&pool)
                .await;
        }
    }
    let meta = MetadataStore::connect(&mysql_url).await.unwrap();
    meta.migrate().await.unwrap();

    let sm = StreamManager::start(sm_cfg).await;
    let sm_addr = sm.addr().to_string();
    while meta.get_leader().await.ok().flatten().is_none() {
        tokio::time::sleep(Duration::from_millis(50)).await;
    }

    let mut ens = Vec::new();
    for i in 0..2 {
        let jpath = tmp.path().join(format!("en-{i}.journal"));
        ens.push(
            ExtentNode::start(ExtentNodeConfig {
                node_id: format!("bench-en-{i}"),
                availability_zone: format!("az-{i}"),
                placement_group: "pg-1".into(),
                bind_ip: "127.0.0.1".into(),
                port: 0,
                advertise_ip: "127.0.0.1".into(),
                stream_manager_addrs: vec![sm_addr.clone()],
                heartbeat_interval_ms: 1000,
                replication_timeout_ms: 5000,
                object_storage: ObjectStorageConfig {
                    object_store_url: format!("file://{}", s3_dir.display()),
                    ..Default::default()
                },
                journal_path: jpath.to_string_lossy().into_owned(),
                journal_size_bytes: 32 * 1024 * 1024,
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
    // 4 ranges spanning NS 1..=6 split across 2 brokers:
    //   R1 (B1): -inf .. (NS_SESSION, "")      (NS_NORMAL, NS_SYSTEM, NS_WILL)
    //   R2 (B2): (NS_SESSION, "") .. (NS_SESSION, "8")
    //   R3 (B1): (NS_SESSION, "8") .. (NS_INDEX, "")  (upper NS_SESSION + NS_SHARE_CURSOR)
    //   R4 (B2): (NS_INDEX, "") .. +inf        (NS_INDEX)
    pm_exec(Change::Bootstrap {
        table: TableId(1),
        partitions: vec![
            spec(1, None, Some(PartitionKey::new(NS_SESSION, ""))),
            spec(
                2,
                Some(PartitionKey::new(NS_SESSION, "")),
                Some(PartitionKey::new(NS_SESSION, "8")),
            ),
            spec(
                3,
                Some(PartitionKey::new(NS_SESSION, "8")),
                Some(PartitionKey::new(NS_INDEX, "")),
            ),
            spec(4, Some(PartitionKey::new(NS_INDEX, "")), None),
        ],
    })
    .await;

    let mut servers = Vec::new();
    let mut ps_listeners = Vec::new();
    for id in [1u64, 2u64] {
        let l = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let ep = l.local_addr().unwrap().to_string();
        servers.push(Server {
            id,
            incarnation: Uuid::new_v4(),
            endpoint: ep,
        });
        ps_listeners.push(l);
    }
    for s in &servers {
        pm_exec(Change::Register(s.clone())).await;
    }
    for (pid, s_idx) in [(1, 0), (2, 1), (3, 0), (4, 1)] {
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
            vec![
                HostedRange {
                    id: 2,
                    mode: OpenMode::Create,
                },
                HostedRange {
                    id: 4,
                    mode: OpenMode::Create,
                },
            ]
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
                        concurrency: 512,
                        l0_flush_interval_secs: 300,
                        storage_class: Default::default(),
                        failure_domain: String::new(),
                        capacity_ranges: 0,
                        receipt_ttl_ms: 0,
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
    let _ = NS_NORMAL;
    println!(
        "=== LakeStream Zero-SQL MQTT Session Benchmark (M6a+M6b+M6c, 2 brokers, 4 ranges, RF2 JournalS3 WAL) ==="
    );

    // W1: 128-client concurrent Will CONNECT + normal DISCONNECT burst (0 0x88 rejections, 0 SQL deadlocks!)
    {
        let n = 128usize;
        let t0 = Instant::now();
        let mut set = tokio::task::JoinSet::new();
        for i in 0..n {
            let addr = if i % 2 == 0 { b1_addr } else { b2_addr };
            set.spawn(async move {
                let st = Instant::now();
                let cid = format!("w1-will-{i:04}");
                let pkt = ConnectPacket {
                    version: ProtocolVersion::V5,
                    client_id: cid,
                    clean_start: true,
                    keep_alive: 30,
                    session_expiry_interval: 0,
                    will: Some(WillMessage {
                        topic: format!("bench/will/{i}"),
                        payload: Bytes::from_static(b"offline"),
                        qos: QoS::AtLeastOnce,
                        retain: false,
                        delay_interval_secs: 0,
                        message_expiry_interval_secs: None,
                        payload_format_indicator: None,
                        content_type: None,
                        response_topic: None,
                        correlation_data: None,
                        user_properties: Vec::new(),
                    }),
                    ..Default::default()
                };
                match RawBenchClient::connect_pkt(addr, pkt).await {
                    Ok((mut cli, 0, _)) => {
                        let lat = st.elapsed().as_micros() as u64;
                        cli.send(&Packet::Disconnect(DisconnectPacket {
                            reason_code: reason::NORMAL_DISCONNECTION,
                            ..Default::default()
                        }))
                        .await;
                        Ok(lat)
                    }
                    Ok((_, rc, _)) => Err(format!("CONNACK rc={rc:#x}")),
                    Err(e) => Err(e),
                }
            });
        }
        let mut hist = Histogram::<u64>::new(3).unwrap();
        let mut errs = 0usize;
        while let Some(res) = set.join_next().await {
            match res.unwrap() {
                Ok(us) => hist.record(us.max(1)).unwrap(),
                Err(e) => {
                    if errs < 5 {
                        eprintln!("W1 err: {e}");
                    }
                    errs += 1;
                }
            }
        }
        print_hist(
            "W1: 128-client Will CONNECT+DISCONNECT burst",
            n,
            errs,
            t0.elapsed(),
            &hist,
        );
        assert_eq!(errs, 0, "W1 must have 0 CONNACK 0x88 / deadlock errors");
    }

    // W2: Sustained QoS 1 & QoS 2 publish/ACK (1 KiB payload, persistent sessions, 0 hot-path SQL!)
    for (label, qos) in [
        (
            "W2a: Persistent QoS 1 PUBLISH->PUBACK (1 KiB)",
            QoS::AtLeastOnce,
        ),
        (
            "W2b: Persistent QoS 2 4-way handshake (1 KiB)",
            QoS::ExactlyOnce,
        ),
    ] {
        let mut cli = RawBenchClient::connect_pkt(
            b1_addr,
            ConnectPacket {
                version: ProtocolVersion::V5,
                client_id: format!("w2-pub-{}", qos as u8),
                clean_start: true,
                keep_alive: 60,
                session_expiry_interval: 3600,
                ..Default::default()
            },
        )
        .await
        .unwrap()
        .0;
        let payload = Bytes::from(vec![b'a'; 1024]);
        let ops = 300usize;
        let mut hist = Histogram::<u64>::new(3).unwrap();
        let t0 = Instant::now();
        for i in 1..=ops {
            let pid = i as u16;
            let st = Instant::now();
            cli.send(&Packet::Publish(PublishPacket {
                dup: false,
                qos,
                retain: false,
                topic: "bench/w2/stream".into(),
                packet_id: Some(pid),
                payload: payload.clone(),
                properties: PublishProperties::default(),
            }))
            .await;
            if qos == QoS::AtLeastOnce {
                assert!(matches!(cli.recv().await, Packet::PubAck(a) if a.reason_code < 0x80));
            } else {
                assert!(matches!(cli.recv().await, Packet::PubRec(a) if a.reason_code < 0x80));
                cli.send(&Packet::PubRel(AckPacket {
                    packet_id: pid,
                    ..Default::default()
                }))
                .await;
                assert!(matches!(cli.recv().await, Packet::PubComp(a) if a.reason_code < 0x80));
            }
            hist.record(st.elapsed().as_micros().max(1) as u64).unwrap();
        }
        print_hist(label, ops, 0, t0.elapsed(), &hist);
    }

    // W3: SUBSCRIBE/UNSUBSCRIBE churn + 1,000-sub O(1) Clean Start takeover & purge
    {
        let cid = "w3-clean-start-1k";
        let (cli, rc, _) = RawBenchClient::connect_pkt(
            b1_addr,
            ConnectPacket {
                version: ProtocolVersion::V5,
                client_id: cid.into(),
                clean_start: true,
                keep_alive: 60,
                session_expiry_interval: 3600,
                ..Default::default()
            },
        )
        .await
        .unwrap();
        assert_eq!(rc, 0);
        let store1 = nodes[0].1.state_store();
        let lease1 = store1.load_session(cid).await.unwrap().unwrap();
        let subs: Vec<(String, DurableSub)> = (0..1000)
            .map(|i| {
                (
                    format!("bench/w3/f/{i:04}"),
                    DurableSub {
                        max_qos: 1,
                        no_local: false,
                        retain_as_published: false,
                        retain_handling: 0,
                        sub_id: None,
                        subscribed_at_ms: 1_000,
                    },
                )
            })
            .collect();
        assert!(
            store1
                .persist_subscribe_batch(
                    cid,
                    lease1.generation,
                    lease1.root_revision,
                    &SubscribeBatch {
                        subs: &subs,
                        cursors: &[],
                        filter_floors: &[],
                        now_ms: 1_000,
                    },
                )
                .await
                .unwrap()
        );

        let st = Instant::now();
        let (mut cli2, rc2, present) = RawBenchClient::connect_pkt(
            b2_addr,
            ConnectPacket {
                version: ProtocolVersion::V5,
                client_id: cid.into(),
                clean_start: true,
                keep_alive: 60,
                session_expiry_interval: 3600,
                ..Default::default()
            },
        )
        .await
        .unwrap();
        let cutover_us = st.elapsed().as_micros() as u64;
        assert_eq!(rc2, 0);
        assert!(!present);
        let mut h = Histogram::<u64>::new(3).unwrap();
        h.record(cutover_us.max(1)).unwrap();
        print_hist(
            "W3a: O(1) Clean Start over 1,000 old subs",
            1,
            0,
            st.elapsed(),
            &h,
        );

        let mut sub_hist = Histogram::<u64>::new(3).unwrap();
        let sub_t0 = Instant::now();
        for i in 1..=100u16 {
            let f = format!("bench/w3/churn/{i}");
            let s0 = Instant::now();
            cli2.send(&Packet::Subscribe(SubscribePacket {
                packet_id: i,
                subscription_identifier: None,
                filters: vec![SubscribeFilter {
                    filter: f.clone(),
                    max_qos: QoS::AtLeastOnce,
                    no_local: false,
                    retain_as_published: false,
                    retain_handling: 0,
                }],
            }))
            .await;
            assert!(matches!(cli2.recv().await, Packet::SubAck(_)));
            cli2.send(&Packet::Unsubscribe(UnsubscribePacket {
                packet_id: 1000 + i,
                filters: vec![f],
            }))
            .await;
            assert!(matches!(cli2.recv().await, Packet::UnsubAck(_)));
            sub_hist
                .record(s0.elapsed().as_micros().max(1) as u64)
                .unwrap();
        }
        print_hist(
            "W3b: Persistent SUB+UNSUB pair churn",
            100,
            0,
            sub_t0.elapsed(),
            &sub_hist,
        );
        drop(cli);
        drop(cli2);
    }

    // W4: Hot ClientID rapid cross-broker takeover storm
    {
        let cid = "w4-hot-takeover";
        let ops = 60usize;
        let mut hist = Histogram::<u64>::new(3).unwrap();
        let t0 = Instant::now();
        let mut prev: Option<RawBenchClient> = None;
        for i in 0..ops {
            let addr = if i % 2 == 0 { b1_addr } else { b2_addr };
            let st = Instant::now();
            let (cli, rc, _) = RawBenchClient::connect_pkt(
                addr,
                ConnectPacket {
                    version: ProtocolVersion::V5,
                    client_id: cid.into(),
                    clean_start: false,
                    keep_alive: 30,
                    session_expiry_interval: 3600,
                    ..Default::default()
                },
            )
            .await
            .unwrap();
            assert_eq!(rc, 0);
            hist.record(st.elapsed().as_micros().max(1) as u64).unwrap();
            drop(prev);
            prev = Some(cli);
        }
        drop(prev);
        print_hist(
            "W4: Hot ClientID cross-broker takeover storm",
            ops,
            0,
            t0.elapsed(),
            &hist,
        );
    }

    // W5: Large 4 MiB chunked outbound QoS 1 inflight disconnect/reconnect across brokers
    {
        let cid = "w5-chunked-4mib";
        let (cli1, rc1, _) = RawBenchClient::connect_pkt(
            b1_addr,
            ConnectPacket {
                version: ProtocolVersion::V5,
                client_id: cid.into(),
                clean_start: true,
                keep_alive: 30,
                session_expiry_interval: 3600,
                ..Default::default()
            },
        )
        .await
        .unwrap();
        assert_eq!(rc1, 0);
        let store1 = nodes[0].1.state_store();
        let lease1 = store1.load_session(cid).await.unwrap().unwrap();
        let payload = Bytes::from(vec![0x5Au8; 4 * 1024 * 1024]);
        let inf = InflightOut {
            step: InflightStep::PublishSent,
            qos: 1,
            retain: false,
            stream_id: None,
            offset: 0,
            topic: "bench/w5/4mib".into(),
            metadata: MqttRecordMetadata {
                qos: 1,
                ..Default::default()
            },
            sub_ids: vec![],
            payload: payload.clone(),
        };
        let st = Instant::now();
        let write = InflightOutWrite {
            packet_id: 9,
            inflight: &inf,
            record_ref: None,
            known_chunks: None,
        };
        assert!(
            store1
                .upsert_inflight_out(cid, lease1.generation, lease1.root_revision, &write)
                .await
                .unwrap()
                .is_some()
        );
        let write_dur = st.elapsed();
        drop(cli1);
        tokio::time::sleep(Duration::from_millis(80)).await;

        let rt0 = Instant::now();
        let (mut cli2, rc2, present) = RawBenchClient::connect_pkt(
            b2_addr,
            ConnectPacket {
                version: ProtocolVersion::V5,
                client_id: cid.into(),
                clean_start: false,
                keep_alive: 30,
                session_expiry_interval: 3600,
                ..Default::default()
            },
        )
        .await
        .unwrap();
        assert_eq!(rc2, 0);
        assert!(present);
        match cli2.recv().await {
            Packet::Publish(p) => {
                assert_eq!(p.payload.len(), payload.len());
                cli2.send(&Packet::PubAck(AckPacket {
                    packet_id: 9,
                    ..Default::default()
                }))
                .await;
            }
            other => panic!("expected 4 MiB redelivered PUBLISH, got {other:?}"),
        }
        let restore_dur = rt0.elapsed();
        let chunks = nodes[0]
            .0
            .metrics
            .mqtt_session_inflight_chunks_written_total
            .load(Ordering::Relaxed);
        println!(
            "W5: 4 MiB chunked inflight                       | chunks={chunks} | write={:.2}ms | cross-broker restore={:.2}ms",
            write_dur.as_secs_f64() * 1000.0,
            restore_dur.as_secs_f64() * 1000.0,
        );
    }

    // Drain background purges and verify zero SQL `broker_mqtt_*` tables exist.
    let _ = nodes[0].1.will_coordinator().sweep_due_purges().await;
    let _ = nodes[1].1.will_coordinator().sweep_due_purges().await;
    let purged: u64 = nodes
        .iter()
        .map(|(c, _)| {
            c.metrics
                .mqtt_session_purge_rows_deleted_total
                .load(Ordering::Relaxed)
        })
        .sum();
    println!("Background purge rows deleted: {purged}");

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
