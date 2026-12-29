//! Multi-host distributed MQTT benchmark driver (M6a + M6b + M6c, zero-SQL `protocol-mqtt`).
//!
//! Subcommands:
//!   1. `bootstrap` — bootstraps a 6-range `TableId(1)` map covering `NS 1..=6` on PM,
//!      registers the 3 PS hosts, and assigns 2 ranges per PS (`1,4 -> PS1`, `2,5 -> PS2`,
//!      `3,6 -> PS3`).
//!   2. `run` — executes end-to-end distributed MQTT benchmarks (B1–B7) over real TCP across
//!      all configured `lake-broker` MQTT endpoints and scrapes Prometheus `/metrics`.

use std::net::SocketAddr;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::{Duration, Instant};

use broker_kv::Managers;
use bytes::{Bytes, BytesMut};
use clap::{Parser, Subcommand};
use hdrhistogram::Histogram;
use partition_api::{
    PartitionId, PartitionKey, RangePartition, TableId,
    control::{Change, Command, PartitionSpec, PmControlRequest, PmReply, PmRequest, Server},
    fb_codec::pm as pm_codec,
};
use protocol_mqtt::codec::{
    AckPacket, ConnectPacket, DisconnectPacket, MqttFrameReader, Packet, ProtocolVersion,
    PublishPacket, PublishProperties, QoS, SubscribeFilter, SubscribePacket, UnsubscribePacket,
    WillMessage, encode_packet_with_policy, reason, write_packet,
};
use protocol_mqtt::index_store::{NS_INDEX, NS_SHARE_CURSOR};
use protocol_mqtt::retained::NS_NORMAL;
use protocol_mqtt::session_store::NS_SESSION;
use protocol_mqtt::will::NS_WILL;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;
use uuid::Uuid;

#[derive(Parser)]
#[command(name = "mqtt_cluster_bench")]
struct Cli {
    #[command(subcommand)]
    cmd: Cmd,
}

#[derive(Subcommand)]
enum Cmd {
    /// Bootstrap 6-range TableId(1) covering NS 1..=6 and assign 2 ranges per PS host.
    Bootstrap {
        #[arg(long)]
        pm_addr: String,
        #[arg(long, default_value = "mqtt-bench-3node")]
        cluster: String,
        /// Comma-separated `id=incarnation_uuid=host:port` entries (3 servers).
        #[arg(long)]
        servers: String,
        /// S3 or file URL template with `{id}` placeholder, e.g. `s3://lake-stream-test/mqtt-bench/r-{id}`.
        #[arg(long)]
        binding_template: String,
    },
    /// Run full distributed MQTT benchmark suite against live brokers.
    Run {
        /// Comma-separated MQTT `host:port` endpoints (e.g. `tx1:1883,tx2:1883,tx3:1883`).
        #[arg(long)]
        brokers: String,
        /// Optional comma-separated HTTP health/metrics `host:port` endpoints.
        #[arg(long, default_value = "")]
        health_addrs: String,
        /// Duration in seconds for sustained multi-client QoS 1/2/shared workloads.
        #[arg(long, default_value_t = 10)]
        duration_secs: u64,
        /// Number of concurrent Will clients for B1 burst.
        #[arg(long, default_value_t = 288)]
        will_burst: usize,
    },
    /// High-connection-scale MQTT benchmark (B8-B11: 100k-200k+ concurrent live clients).
    Scale {
        /// Comma-separated MQTT `host:port` endpoints across brokers.
        #[arg(long)]
        brokers: String,
        /// Optional comma-separated HTTP health/metrics `host:port` endpoints.
        #[arg(long, default_value = "")]
        health_addrs: String,
        /// Total concurrent live MQTT v5 clients to establish across all brokers.
        #[arg(long, default_value_t = 100_000)]
        clients: usize,
        /// Max concurrent in-flight CONNECT+SUBSCRIBE handshakes during ramp-up.
        #[arg(long, default_value_t = 1024)]
        ramp_concurrency: usize,
        /// Session expiry interval for scaled clients (0 = ephemeral, >0 = persistent in NS_SESSION).
        #[arg(long, default_value_t = 0)]
        session_expiry_secs: u32,
        /// Number of QoS 0 broadcast messages fanned out to all `clients` subscribers (B10a).
        #[arg(long, default_value_t = 3)]
        fanout_msgs: usize,
        /// Number of clients performing a simultaneous cross-broker reconnect wave (B11).
        #[arg(long, default_value_t = 10_000)]
        reconnect_wave: usize,
        /// Duration in seconds for background 32w persistent QoS 1 load under full connections (B9).
        #[arg(long, default_value_t = 10)]
        qos1_duration_secs: u64,
    },
}

struct MqttClient {
    stream: TcpStream,
    reader: MqttFrameReader,
}

impl MqttClient {
    async fn connect(addr: SocketAddr, pkt: ConnectPacket) -> Result<(Self, u8, bool), String> {
        let stream = tokio::time::timeout(Duration::from_secs(10), TcpStream::connect(addr))
            .await
            .map_err(|_| format!("connect timeout to {addr}"))?
            .map_err(|e| format!("tcp connect to {addr}: {e}"))?;
        let _ = stream.set_nodelay(true);
        let mut cli = Self {
            stream,
            reader: MqttFrameReader::new(16 * 1024 * 1024),
        };
        cli.send(&Packet::Connect(pkt)).await?;
        match cli.recv_timeout(Duration::from_secs(15)).await? {
            Packet::ConnAck(a) => Ok((cli, a.reason_code, a.session_present)),
            other => Err(format!("expected CONNACK, got {other:?}")),
        }
    }

    async fn send(&mut self, pkt: &Packet) -> Result<(), String> {
        write_packet(&mut self.stream, ProtocolVersion::V5, pkt)
            .await
            .map_err(|e| format!("write packet: {e}"))
    }

    async fn recv_timeout(&mut self, dur: Duration) -> Result<Packet, String> {
        tokio::time::timeout(dur, async {
            loop {
                if let Some(pkt) = self
                    .reader
                    .try_decode(Some(ProtocolVersion::V5))
                    .map_err(|e| format!("decode: {e}"))?
                {
                    return Ok(pkt);
                }
                let n = self
                    .reader
                    .read_more(&mut self.stream)
                    .await
                    .map_err(|e| format!("read: {e}"))?;
                if n == 0 {
                    return Err("EOF".to_string());
                }
            }
        })
        .await
        .map_err(|_| "recv timeout".to_string())?
    }
}

fn connect_v5(client_id: String, clean_start: bool, expiry: u32) -> ConnectPacket {
    ConnectPacket {
        version: ProtocolVersion::V5,
        client_id,
        clean_start,
        keep_alive: 60,
        session_expiry_interval: expiry,
        ..Default::default()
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
    let p50 = hist.value_at_quantile(0.50) as f64 / 1000.0;
    let p95 = hist.value_at_quantile(0.95) as f64 / 1000.0;
    let p99 = hist.value_at_quantile(0.99) as f64 / 1000.0;
    let max = hist.max() as f64 / 1000.0;
    println!(
        "{name:<52} | ops={ops:>7} | err={errors:>3} | {ops_sec:>8.1} ops/s | {mb_sec:>6.2} MiB/s | p50={p50:>6.2}ms p95={p95:>6.2}ms p99={p99:>6.2}ms max={max:>6.2}ms"
    );
}

async fn pm_exec(endpoint: &str, managers: &Managers, change: Change) {
    let dir = managers.directory().await.expect("pm directory");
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

async fn scrape_metrics(addr: &str) -> String {
    let Ok(mut s) = TcpStream::connect(addr).await else {
        return String::new();
    };
    let req = format!("GET /metrics HTTP/1.1\r\nHost: {addr}\r\nConnection: close\r\n\r\n");
    if s.write_all(req.as_bytes()).await.is_err() {
        return String::new();
    }
    let mut raw = String::new();
    let _ = s.read_to_string(&mut raw).await;
    raw
}

#[tokio::main(flavor = "multi_thread", worker_threads = 16)]
async fn main() {
    let cli = Cli::parse();
    match cli.cmd {
        Cmd::Bootstrap {
            pm_addr,
            cluster,
            servers,
            binding_template,
        } => {
            let managers = Managers {
                cluster,
                endpoints: vec![pm_addr.clone()],
            };
            let parsed_servers: Vec<Server> = servers
                .split(',')
                .map(|entry| {
                    let parts: Vec<&str> = entry.split('=').collect();
                    assert_eq!(parts.len(), 3, "server entry must be id=uuid=host:port");
                    Server {
                        id: parts[0].parse().expect("server id"),
                        incarnation: Uuid::parse_str(parts[1]).expect("incarnation uuid"),
                        endpoint: parts[2].to_string(),
                    }
                })
                .collect();
            assert!(!parsed_servers.is_empty(), "expected at least 1 server");

            let spec =
                |id: u64, lower: Option<PartitionKey>, upper: Option<PartitionKey>| PartitionSpec {
                    range: RangePartition {
                        id: PartitionId(id),
                        table: TableId(1),
                        lower,
                        upper,
                    },
                    generation: Uuid::new_v4(),
                    binding: binding_template.replace("{id}", &id.to_string()),
                    managed_failover: true,
                };
            let partitions: Vec<PartitionSpec> = if parsed_servers.len() == 5 {
                // 10 ranges covering NS 1..=6 balanced evenly across 5 hosts (2 ranges/host),
                // sharding both NS_SESSION (4 ranges) and NS_INDEX (2 ranges) across hosts:
                //   R1  (s0): -inf .. (NS_NORMAL, "m")
                //   R2  (s1): (NS_NORMAL, "m") .. (NS_WILL, "")
                //   R3  (s2): (NS_WILL, "") .. (NS_SESSION, "")
                //   R4  (s3): (NS_SESSION, "") .. (NS_SESSION, "4")
                //   R5  (s4): (NS_SESSION, "4") .. (NS_SESSION, "8")
                //   R6  (s0): (NS_SESSION, "8") .. (NS_SESSION, "c")
                //   R7  (s1): (NS_SESSION, "c") .. (NS_SHARE_CURSOR, "")
                //   R8  (s2): (NS_SHARE_CURSOR, "") .. (NS_INDEX, "")
                //   R9  (s3): (NS_INDEX, "") .. (NS_INDEX, "O")       [C/E/G index keys]
                //   R10 (s4): (NS_INDEX, "O") .. +inf                 [O/P/T/W index keys]
                vec![
                    spec(1, None, Some(PartitionKey::new(NS_NORMAL, "m"))),
                    spec(
                        2,
                        Some(PartitionKey::new(NS_NORMAL, "m")),
                        Some(PartitionKey::new(NS_WILL, "")),
                    ),
                    spec(
                        3,
                        Some(PartitionKey::new(NS_WILL, "")),
                        Some(PartitionKey::new(NS_SESSION, "")),
                    ),
                    spec(
                        4,
                        Some(PartitionKey::new(NS_SESSION, "")),
                        Some(PartitionKey::new(NS_SESSION, "4")),
                    ),
                    spec(
                        5,
                        Some(PartitionKey::new(NS_SESSION, "4")),
                        Some(PartitionKey::new(NS_SESSION, "8")),
                    ),
                    spec(
                        6,
                        Some(PartitionKey::new(NS_SESSION, "8")),
                        Some(PartitionKey::new(NS_SESSION, "c")),
                    ),
                    spec(
                        7,
                        Some(PartitionKey::new(NS_SESSION, "c")),
                        Some(PartitionKey::new(NS_SHARE_CURSOR, "")),
                    ),
                    spec(
                        8,
                        Some(PartitionKey::new(NS_SHARE_CURSOR, "")),
                        Some(PartitionKey::new(NS_INDEX, "")),
                    ),
                    spec(
                        9,
                        Some(PartitionKey::new(NS_INDEX, "")),
                        Some(PartitionKey::new(NS_INDEX, "O")),
                    ),
                    spec(10, Some(PartitionKey::new(NS_INDEX, "O")), None),
                ]
            } else {
                // 6 ranges covering NS 1..=6 balanced round-robin across servers (default 3 hosts):
                vec![
                    spec(1, None, Some(PartitionKey::new(NS_NORMAL, "m"))),
                    spec(
                        2,
                        Some(PartitionKey::new(NS_NORMAL, "m")),
                        Some(PartitionKey::new(NS_SESSION, "")),
                    ),
                    spec(
                        3,
                        Some(PartitionKey::new(NS_SESSION, "")),
                        Some(PartitionKey::new(NS_SESSION, "55")),
                    ),
                    spec(
                        4,
                        Some(PartitionKey::new(NS_SESSION, "55")),
                        Some(PartitionKey::new(NS_SESSION, "aa")),
                    ),
                    spec(
                        5,
                        Some(PartitionKey::new(NS_SESSION, "aa")),
                        Some(PartitionKey::new(NS_INDEX, "")),
                    ),
                    spec(6, Some(PartitionKey::new(NS_INDEX, "")), None),
                ]
            };
            let n_ranges = partitions.len();
            pm_exec(
                &pm_addr,
                &managers,
                Change::Bootstrap {
                    table: TableId(1),
                    partitions,
                },
            )
            .await;

            for srv in &parsed_servers {
                pm_exec(&pm_addr, &managers, Change::Register(srv.clone())).await;
            }
            for idx in 0..n_ranges {
                let pid = (idx + 1) as u64;
                let srv = &parsed_servers[idx % parsed_servers.len()];
                pm_exec(
                    &pm_addr,
                    &managers,
                    Change::Assign {
                        partition: PartitionId(pid),
                        expected_epoch: 0,
                        server_id: srv.id,
                        incarnation: srv.incarnation,
                    },
                )
                .await;
            }
            println!(
                "Bootstrapped {n_ranges}-range MQTT TableId(1) (NS 1..=6) across {} PS hosts successfully.",
                parsed_servers.len()
            );
        }

        Cmd::Run {
            brokers,
            health_addrs,
            duration_secs,
            will_burst,
        } => {
            let addrs: Vec<SocketAddr> = brokers
                .split(',')
                .map(|s| s.trim().parse().expect("valid broker SocketAddr"))
                .collect();
            assert!(!addrs.is_empty());
            println!("=== 3-Host Distributed Zero-SQL MQTT Benchmark (M6a+M6b+M6c) ===");
            println!("Brokers: {addrs:?} | duration={duration_secs}s | will_burst={will_burst}");
            println!();

            // ── B1: Concurrent Will CONNECT + normal DISCONNECT burst across all 3 brokers ──
            {
                let t0 = Instant::now();
                let mut set = tokio::task::JoinSet::new();
                for i in 0..will_burst {
                    let addr = addrs[i % addrs.len()];
                    set.spawn(async move {
                        let st = Instant::now();
                        let cid = format!("b1-will-{i:04}");
                        let mut pkt = connect_v5(cid, true, 0);
                        pkt.will = Some(WillMessage {
                            topic: format!("bench/will/b1/{i}"),
                            payload: Bytes::from_static(b"offline-payload"),
                            qos: QoS::AtLeastOnce,
                            retain: false,
                            delay_interval_secs: 0,
                            message_expiry_interval_secs: None,
                            payload_format_indicator: None,
                            content_type: None,
                            response_topic: None,
                            correlation_data: None,
                            user_properties: Vec::new(),
                        });
                        match MqttClient::connect(addr, pkt).await {
                            Ok((mut cli, 0, _)) => {
                                let lat = st.elapsed().as_micros() as u64;
                                let _ = cli
                                    .send(&Packet::Disconnect(DisconnectPacket {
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
                                eprintln!("  [B1 err] {e}");
                            }
                            errs += 1;
                        }
                    }
                }
                print_row(
                    &format!("B1: {will_burst}-client Will CONNECT+DISCONNECT burst"),
                    will_burst - errs,
                    0,
                    errs,
                    t0.elapsed(),
                    &hist,
                );
            }

            // ── B2: Cross-broker QoS 1 fan-out (pub on tx1 -> sub on tx2 & tx3, 1 KiB) ──
            {
                let topic = "bench/b2/cross";
                let mut subs = Vec::new();
                for (i, &addr) in addrs.iter().enumerate().skip(1) {
                    let (mut sub, rc, _) =
                        MqttClient::connect(addr, connect_v5(format!("b2-sub-{i}"), true, 0))
                            .await
                            .unwrap();
                    assert_eq!(rc, 0);
                    sub.send(&Packet::Subscribe(SubscribePacket {
                        packet_id: 1,
                        subscription_identifier: None,
                        filters: vec![SubscribeFilter {
                            filter: topic.into(),
                            max_qos: QoS::AtLeastOnce,
                            no_local: false,
                            retain_as_published: false,
                            retain_handling: 0,
                        }],
                    }))
                    .await
                    .unwrap();
                    assert!(matches!(
                        sub.recv_timeout(Duration::from_secs(5)).await.unwrap(),
                        Packet::SubAck(_)
                    ));
                    subs.push(sub);
                }
                tokio::time::sleep(Duration::from_millis(300)).await;

                let (mut pub_cli, rc, _) =
                    MqttClient::connect(addrs[0], connect_v5("b2-pub".into(), true, 0))
                        .await
                        .unwrap();
                assert_eq!(rc, 0);

                let payload = Bytes::from(vec![b'x'; 1024]);
                let n = 300usize;
                let mut pub_hist = Histogram::<u64>::new(3).unwrap();
                let mut e2e_hist = Histogram::<u64>::new(3).unwrap();
                let t0 = Instant::now();
                for i in 1..=n {
                    let pid = i as u16;
                    let st = Instant::now();
                    pub_cli
                        .send(&Packet::Publish(PublishPacket {
                            dup: false,
                            qos: QoS::AtLeastOnce,
                            retain: false,
                            topic: topic.into(),
                            packet_id: Some(pid),
                            payload: payload.clone(),
                            properties: PublishProperties::default(),
                        }))
                        .await
                        .unwrap();
                    assert!(matches!(
                        pub_cli.recv_timeout(Duration::from_secs(5)).await.unwrap(),
                        Packet::PubAck(_)
                    ));
                    pub_hist
                        .record(st.elapsed().as_micros().max(1) as u64)
                        .unwrap();
                    for sub in &mut subs {
                        match sub.recv_timeout(Duration::from_secs(5)).await.unwrap() {
                            Packet::Publish(p) => {
                                if let Some(spid) = p.packet_id {
                                    sub.send(&Packet::PubAck(AckPacket {
                                        packet_id: spid,
                                        ..Default::default()
                                    }))
                                    .await
                                    .unwrap();
                                }
                            }
                            other => panic!("B2 sub expected PUBLISH, got {other:?}"),
                        }
                    }
                    e2e_hist
                        .record(st.elapsed().as_micros().max(1) as u64)
                        .unwrap();
                }
                print_row(
                    "B2a: Cross-broker QoS 1 PUB->PUBACK (tx1, 1 KiB)",
                    n,
                    n * 1024,
                    0,
                    t0.elapsed(),
                    &pub_hist,
                );
                print_row(
                    "B2b: Cross-broker QoS 1 E2E (tx1->tx2+tx3, 1 KiB)",
                    n,
                    n * 1024,
                    0,
                    t0.elapsed(),
                    &e2e_hist,
                );
            }

            // ── B3: Multi-client concurrent persistent QoS 1 (32w, 64w) & QoS 2 (16w, 32w) ──
            for (label, workers, qos) in [
                (
                    "B3a: Persistent QoS 1 (32w, 3 brokers, 1 KiB)",
                    32usize,
                    QoS::AtLeastOnce,
                ),
                (
                    "B3b: Persistent QoS 1 (64w, 3 brokers, 1 KiB)",
                    64usize,
                    QoS::AtLeastOnce,
                ),
                (
                    "B3c: Persistent QoS 2 (16w, 3 brokers, 1 KiB)",
                    16usize,
                    QoS::ExactlyOnce,
                ),
                (
                    "B3d: Persistent QoS 2 (32w, 3 brokers, 1 KiB)",
                    32usize,
                    QoS::ExactlyOnce,
                ),
            ] {
                let deadline = Instant::now() + Duration::from_secs(duration_secs);
                let payload = Bytes::from(vec![b'p'; 1024]);
                let mut set = tokio::task::JoinSet::new();
                let t0 = Instant::now();
                for w in 0..workers {
                    let addr = addrs[w % addrs.len()];
                    let p = payload.clone();
                    set.spawn(async move {
                        let cid = format!("b3-q{}-w{w:03}", qos as u8);
                        let (mut cli, rc, _) =
                            MqttClient::connect(addr, connect_v5(cid, true, 3600)).await?;
                        if rc != 0 {
                            return Err(format!("CONNACK rc={rc:#x}"));
                        }
                        let mut hist = Histogram::<u64>::new(3).unwrap();
                        let mut ops = 0usize;
                        let mut errs = 0usize;
                        let mut pid = 1u16;
                        let topic = format!("bench/b3/q{}/w{}", qos as u8, w % 8);
                        while Instant::now() < deadline {
                            let st = Instant::now();
                            if cli
                                .send(&Packet::Publish(PublishPacket {
                                    dup: false,
                                    qos,
                                    retain: false,
                                    topic: topic.clone(),
                                    packet_id: Some(pid),
                                    payload: p.clone(),
                                    properties: PublishProperties::default(),
                                }))
                                .await
                                .is_err()
                            {
                                errs += 1;
                                break;
                            }
                            let ok = if qos == QoS::AtLeastOnce {
                                matches!(
                                    cli.recv_timeout(Duration::from_secs(10)).await,
                                    Ok(Packet::PubAck(a)) if a.reason_code < 0x80
                                )
                            } else {
                                match cli.recv_timeout(Duration::from_secs(10)).await {
                                    Ok(Packet::PubRec(a)) if a.reason_code < 0x80 => {
                                        let _ = cli
                                            .send(&Packet::PubRel(AckPacket {
                                                packet_id: pid,
                                                ..Default::default()
                                            }))
                                            .await;
                                        matches!(
                                            cli.recv_timeout(Duration::from_secs(10)).await,
                                            Ok(Packet::PubComp(c)) if c.reason_code < 0x80
                                        )
                                    }
                                    _ => false,
                                }
                            };
                            if ok {
                                ops += 1;
                                hist.record(st.elapsed().as_micros().max(1) as u64).unwrap();
                            } else {
                                errs += 1;
                                break;
                            }
                            pid = if pid == u16::MAX { 1 } else { pid + 1 };
                        }
                        let _ = cli
                            .send(&Packet::Disconnect(DisconnectPacket {
                                reason_code: reason::NORMAL_DISCONNECTION,
                                session_expiry_interval: Some(0),
                                ..Default::default()
                            }))
                            .await;
                        Ok::<_, String>((ops, errs, hist))
                    });
                }
                let mut total_ops = 0usize;
                let mut total_errs = 0usize;
                let mut merged = Histogram::<u64>::new(3).unwrap();
                while let Some(res) = set.join_next().await {
                    match res.unwrap() {
                        Ok((ops, errs, h)) => {
                            total_ops += ops;
                            total_errs += errs;
                            merged.add(&h).unwrap();
                        }
                        Err(e) => {
                            if total_errs < 5 {
                                eprintln!("  [B3 err] {e}");
                            }
                            total_errs += 1;
                        }
                    }
                }
                print_row(
                    label,
                    total_ops,
                    total_ops * 1024,
                    total_errs,
                    t0.elapsed(),
                    &merged,
                );
            }

            // ── B4: Retained PUBLISH (16w across 3 brokers, 1 KiB) + Wildcard SUBSCRIBE ──
            {
                let payload = Bytes::from(vec![b'r'; 1024]);
                let deadline = Instant::now() + Duration::from_secs(duration_secs.min(8));
                let mut set = tokio::task::JoinSet::new();
                let t0 = Instant::now();
                for w in 0..16usize {
                    let addr = addrs[w % addrs.len()];
                    let p = payload.clone();
                    set.spawn(async move {
                        let (mut cli, rc, _) = MqttClient::connect(
                            addr,
                            connect_v5(format!("b4-ret-{w:02}"), true, 0),
                        )
                        .await
                        .unwrap();
                        assert_eq!(rc, 0);
                        let mut hist = Histogram::<u64>::new(3).unwrap();
                        let mut ops = 0usize;
                        let mut pid = 1u16;
                        while Instant::now() < deadline {
                            let topic = if ops % 2 == 0 {
                                format!("factory/line-{}/t-{w:02}", (ops / 2) % 4)
                            } else {
                                format!("sensors/line-{}/t-{w:02}", (ops / 2) % 4)
                            };
                            let st = Instant::now();
                            cli.send(&Packet::Publish(PublishPacket {
                                dup: false,
                                qos: QoS::AtLeastOnce,
                                retain: true,
                                topic,
                                packet_id: Some(pid),
                                payload: p.clone(),
                                properties: PublishProperties::default(),
                            }))
                            .await
                            .unwrap();
                            assert!(matches!(
                                cli.recv_timeout(Duration::from_secs(10)).await.unwrap(),
                                Packet::PubAck(a) if a.reason_code < 0x80
                            ));
                            hist.record(st.elapsed().as_micros().max(1) as u64).unwrap();
                            ops += 1;
                            pid = if pid == u16::MAX { 1 } else { pid + 1 };
                        }
                        (ops, hist)
                    });
                }
                let mut total_ops = 0usize;
                let mut merged = Histogram::<u64>::new(3).unwrap();
                while let Some(res) = set.join_next().await {
                    let (ops, h) = res.unwrap();
                    total_ops += ops;
                    merged.add(&h).unwrap();
                }
                print_row(
                    "B4a: Cross-broker Retained PUB (16w, 1 KiB)",
                    total_ops,
                    total_ops * 1024,
                    0,
                    t0.elapsed(),
                    &merged,
                );

                // Wildcard retained scan across `factory/#` (64 retained topics).
                let (mut sub, rc, _) =
                    MqttClient::connect(addrs[1], connect_v5("b4-wild-sub".into(), true, 0))
                        .await
                        .unwrap();
                assert_eq!(rc, 0);
                let mut w_hist = Histogram::<u64>::new(3).unwrap();
                let wt0 = Instant::now();
                let w_ops = 50usize;
                for i in 1..=w_ops {
                    let st = Instant::now();
                    sub.send(&Packet::Subscribe(SubscribePacket {
                        packet_id: i as u16,
                        subscription_identifier: None,
                        filters: vec![SubscribeFilter {
                            filter: "factory/#".into(),
                            max_qos: QoS::AtMostOnce,
                            no_local: false,
                            retain_as_published: false,
                            retain_handling: 0,
                        }],
                    }))
                    .await
                    .unwrap();
                    assert!(matches!(
                        sub.recv_timeout(Duration::from_secs(5)).await.unwrap(),
                        Packet::SubAck(_)
                    ));
                    for _ in 0..64 {
                        assert!(matches!(
                            sub.recv_timeout(Duration::from_secs(5)).await.unwrap(),
                            Packet::Publish(_)
                        ));
                    }
                    w_hist
                        .record(st.elapsed().as_micros().max(1) as u64)
                        .unwrap();
                }
                print_row(
                    "B4b: Wildcard Retained SUB `factory/#` (64 msgs)",
                    w_ops,
                    w_ops * 64 * 1024,
                    0,
                    wt0.elapsed(),
                    &w_hist,
                );
            }

            // ── B5: `$share/workers/bench/b5/#` 2/broker balanced QoS 1 delivery (M6b) ──
            {
                let consumers = addrs.len() * 2;
                let expected = 600usize;
                let received = Arc::new(AtomicUsize::new(0));
                let mut consumer_tasks = Vec::new();
                for c in 0..consumers {
                    let addr = addrs[c % addrs.len()];
                    let recv_cnt = Arc::clone(&received);
                    let (mut cli, rc, _) =
                        MqttClient::connect(addr, connect_v5(format!("b5-share-c{c}"), true, 0))
                            .await
                            .unwrap();
                    assert_eq!(rc, 0);
                    cli.send(&Packet::Subscribe(SubscribePacket {
                        packet_id: 1,
                        subscription_identifier: None,
                        filters: vec![SubscribeFilter {
                            filter: "$share/workers/bench/b5/#".into(),
                            max_qos: QoS::AtLeastOnce,
                            no_local: false,
                            retain_as_published: false,
                            retain_handling: 0,
                        }],
                    }))
                    .await
                    .unwrap();
                    assert!(matches!(
                        cli.recv_timeout(Duration::from_secs(5)).await.unwrap(),
                        Packet::SubAck(_)
                    ));
                    consumer_tasks.push(tokio::spawn(async move {
                        let mut local = 0usize;
                        while recv_cnt.load(Ordering::Relaxed) < expected {
                            if let Ok(Packet::Publish(p)) =
                                cli.recv_timeout(Duration::from_millis(200)).await
                            {
                                if let Some(pid) = p.packet_id {
                                    let _ = cli
                                        .send(&Packet::PubAck(AckPacket {
                                            packet_id: pid,
                                            ..Default::default()
                                        }))
                                        .await;
                                }
                                local += 1;
                                recv_cnt.fetch_add(1, Ordering::Relaxed);
                            }
                        }
                        local
                    }));
                }
                tokio::time::sleep(Duration::from_millis(400)).await;

                let (mut pub_cli, rc, _) =
                    MqttClient::connect(addrs[0], connect_v5("b5-pub".into(), true, 0))
                        .await
                        .unwrap();
                assert_eq!(rc, 0);
                let payload = Bytes::from(vec![b's'; 1024]);
                let t0 = Instant::now();
                let mut hist = Histogram::<u64>::new(3).unwrap();
                for i in 1..=expected {
                    let st = Instant::now();
                    pub_cli
                        .send(&Packet::Publish(PublishPacket {
                            dup: false,
                            qos: QoS::AtLeastOnce,
                            retain: false,
                            topic: format!("bench/b5/job-{}", i % 16),
                            packet_id: Some(i as u16),
                            payload: payload.clone(),
                            properties: PublishProperties::default(),
                        }))
                        .await
                        .unwrap();
                    assert!(matches!(
                        pub_cli.recv_timeout(Duration::from_secs(5)).await.unwrap(),
                        Packet::PubAck(_)
                    ));
                    hist.record(st.elapsed().as_micros().max(1) as u64).unwrap();
                }
                let mut per_consumer = Vec::new();
                for t in consumer_tasks {
                    per_consumer.push(t.await.unwrap());
                }
                print_row(
                    &format!("B5: $share QoS 1 {consumers}-consumer (NS_SHARE_CURSOR)"),
                    expected,
                    expected * 1024,
                    0,
                    t0.elapsed(),
                    &hist,
                );
                println!(
                    "    $share per-consumer deliveries across {} brokers: {per_consumer:?}",
                    addrs.len()
                );
            }

            // ── B6: Persistent SUB+UNSUB churn + O(1) Clean Start (1,000 subs) + Hot takeover ──
            {
                let cid = "b6-clean-1k";
                let (mut c1, rc, _) =
                    MqttClient::connect(addrs[0], connect_v5(cid.into(), true, 3600))
                        .await
                        .unwrap();
                assert_eq!(rc, 0);
                // Subscribe 1,000 filters in 10 packets of 100.
                for batch in 0..10u16 {
                    let filters: Vec<SubscribeFilter> = (0..100u16)
                        .map(|j| SubscribeFilter {
                            filter: format!("bench/b6/f/{:04}", batch * 100 + j),
                            max_qos: QoS::AtLeastOnce,
                            no_local: false,
                            retain_as_published: false,
                            retain_handling: 0,
                        })
                        .collect();
                    c1.send(&Packet::Subscribe(SubscribePacket {
                        packet_id: batch + 1,
                        subscription_identifier: None,
                        filters,
                    }))
                    .await
                    .unwrap();
                    assert!(matches!(
                        c1.recv_timeout(Duration::from_secs(10)).await.unwrap(),
                        Packet::SubAck(_)
                    ));
                }

                // O(1) Clean Start takeover from tx1 -> tx2 over 1,000 old subscriptions!
                let st = Instant::now();
                let (mut c2, rc2, present) =
                    MqttClient::connect(addrs[1], connect_v5(cid.into(), true, 3600))
                        .await
                        .unwrap();
                let cs_us = st.elapsed().as_micros().max(1) as u64;
                assert_eq!(rc2, 0);
                assert!(!present);
                let mut cs_h = Histogram::<u64>::new(3).unwrap();
                cs_h.record(cs_us).unwrap();
                print_row(
                    "B6a: O(1) Clean Start tx1->tx2 (1,000 old subs)",
                    1,
                    0,
                    0,
                    st.elapsed(),
                    &cs_h,
                );

                // Persistent SUB+UNSUB churn on tx2.
                let mut sub_h = Histogram::<u64>::new(3).unwrap();
                let st0 = Instant::now();
                for i in 1..=100u16 {
                    let f = format!("bench/b6/churn/{i}");
                    let s0 = Instant::now();
                    c2.send(&Packet::Subscribe(SubscribePacket {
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
                    .await
                    .unwrap();
                    assert!(matches!(
                        c2.recv_timeout(Duration::from_secs(5)).await.unwrap(),
                        Packet::SubAck(_)
                    ));
                    c2.send(&Packet::Unsubscribe(UnsubscribePacket {
                        packet_id: 1000 + i,
                        filters: vec![f],
                    }))
                    .await
                    .unwrap();
                    assert!(matches!(
                        c2.recv_timeout(Duration::from_secs(5)).await.unwrap(),
                        Packet::UnsubAck(_)
                    ));
                    sub_h
                        .record(s0.elapsed().as_micros().max(1) as u64)
                        .unwrap();
                }
                print_row(
                    "B6b: Persistent SUB+UNSUB churn (tx2, zero SQL)",
                    100,
                    0,
                    0,
                    st0.elapsed(),
                    &sub_h,
                );
                drop(c1);
                drop(c2);

                // Hot ClientID rapid 3-broker takeover storm (tx1 -> tx2 -> tx3 -> ...).
                let hot_cid = "b6-hot-3host";
                let mut prev: Option<MqttClient> = None;
                let mut tk_h = Histogram::<u64>::new(3).unwrap();
                let tk0 = Instant::now();
                let n = 60usize;
                for i in 0..n {
                    let addr = addrs[i % addrs.len()];
                    let s0 = Instant::now();
                    let (cli, rc, _) =
                        MqttClient::connect(addr, connect_v5(hot_cid.into(), false, 3600))
                            .await
                            .unwrap();
                    assert_eq!(rc, 0);
                    tk_h.record(s0.elapsed().as_micros().max(1) as u64).unwrap();
                    drop(prev);
                    prev = Some(cli);
                }
                drop(prev);
                print_row(
                    "B6c: Hot ClientID 3-broker takeover storm",
                    n,
                    0,
                    0,
                    tk0.elapsed(),
                    &tk_h,
                );
            }

            // ── B7: 768 KiB chunked outbound QoS 1 inflight cross-broker delivery ──
            {
                let topic = "bench/b7/768kib";
                let cid = "b7-big-sub";
                let (mut sub1, rc, _) =
                    MqttClient::connect(addrs[0], connect_v5(cid.into(), true, 3600))
                        .await
                        .unwrap();
                assert_eq!(rc, 0);
                sub1.send(&Packet::Subscribe(SubscribePacket {
                    packet_id: 1,
                    subscription_identifier: None,
                    filters: vec![SubscribeFilter {
                        filter: topic.into(),
                        max_qos: QoS::AtLeastOnce,
                        no_local: false,
                        retain_as_published: false,
                        retain_handling: 0,
                    }],
                }))
                .await
                .unwrap();
                assert!(matches!(
                    sub1.recv_timeout(Duration::from_secs(5)).await.unwrap(),
                    Packet::SubAck(_)
                ));
                tokio::time::sleep(Duration::from_millis(200)).await;

                // Publish 768 KiB QoS 1 message (> 512 KiB INFLIGHT_CHUNK_BYTES -> 2 chunked K rows,
                // while fitting inside JournalS3's 1 MiB max single-record journal payload).
                let big = Bytes::from(vec![0x5Au8; 768 * 1024]);
                let (mut pub1, rc_p, _) =
                    MqttClient::connect(addrs[2], connect_v5("b7-big-pub".into(), true, 0))
                        .await
                        .unwrap();
                assert_eq!(rc_p, 0);
                let pub_t0 = Instant::now();
                pub1.send(&Packet::Publish(PublishPacket {
                    dup: false,
                    qos: QoS::AtLeastOnce,
                    retain: false,
                    topic: topic.into(),
                    packet_id: Some(1),
                    payload: big.clone(),
                    properties: PublishProperties::default(),
                }))
                .await
                .unwrap();
                assert!(matches!(
                    pub1.recv_timeout(Duration::from_secs(10)).await.unwrap(),
                    Packet::PubAck(a) if a.reason_code < 0x80
                ));
                let pub_ms = pub_t0.elapsed().as_secs_f64() * 1000.0;

                // Receive on tx1 WITHOUT sending PUBACK, then drop socket abruptly -> must redeliver on tx2!
                match sub1.recv_timeout(Duration::from_secs(10)).await.unwrap() {
                    Packet::Publish(p) => assert_eq!(p.payload.len(), big.len()),
                    other => panic!("B7 expected initial 768 KiB PUBLISH, got {other:?}"),
                }
                drop(sub1);
                tokio::time::sleep(Duration::from_millis(250)).await;

                let rest_t0 = Instant::now();
                let (mut sub2, rc2, present) =
                    MqttClient::connect(addrs[1], connect_v5(cid.into(), false, 3600))
                        .await
                        .unwrap();
                assert_eq!(rc2, 0);
                assert!(present);
                match sub2.recv_timeout(Duration::from_secs(15)).await.unwrap() {
                    Packet::Publish(p) => {
                        assert!(p.dup);
                        assert_eq!(p.payload.len(), big.len());
                        if let Some(pid) = p.packet_id {
                            sub2.send(&Packet::PubAck(AckPacket {
                                packet_id: pid,
                                ..Default::default()
                            }))
                            .await
                            .unwrap();
                        }
                    }
                    other => {
                        panic!("B7 expected redelivered 768 KiB PUBLISH on tx2, got {other:?}")
                    }
                }
                let rest_ms = rest_t0.elapsed().as_secs_f64() * 1000.0;
                println!(
                    "B7: 768 KiB chunked inflight (tx3->tx1->redeliver tx2) | pub={pub_ms:.2}ms | cross-broker restore={rest_ms:.2}ms"
                );
            }

            // ── Scrape Prometheus metrics across all 3 brokers ──
            if !health_addrs.is_empty() {
                println!("\n=== Per-Broker Prometheus Telemetry ===");
                for ha in health_addrs.split(',').filter(|s| !s.trim().is_empty()) {
                    let body = scrape_metrics(ha.trim()).await;
                    println!("--- {ha} ---");
                    for line in body.lines() {
                        if line.starts_with("lake_broker_mqtt_session_")
                            || line.starts_with("lake_broker_kv_pm_refreshes_total")
                            || line.starts_with("lake_partition_store_writes_total")
                            || line.starts_with("lake_partition_store_await_durable_")
                        {
                            println!("  {line}");
                        }
                    }
                }
            }
        }
        Cmd::Scale {
            brokers,
            health_addrs,
            clients,
            ramp_concurrency,
            session_expiry_secs,
            fanout_msgs,
            reconnect_wave,
            qos1_duration_secs,
        } => {
            let suite_cfg = ScaleSuiteConfig {
                brokers: &brokers,
                health_addrs: &health_addrs,
                clients,
                ramp_concurrency: ramp_concurrency.max(1),
                session_expiry_secs,
                fanout_msgs,
                reconnect_wave: reconnect_wave.min(clients),
                qos1_duration_secs,
            };
            run_scale_suite(suite_cfg).await;
        }
    }
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum ScalePhase {
    Hold,
    Ping,
    ReconnectWave,
    Shutdown,
}

/// Zero-heap-retention MQTT v5 packet reader for 100k+ concurrent scale connections.
/// Reads 1 fixed-header byte (optionally pre-read as `first_byte`), varint remaining length,
/// and drains the payload using a tiny stack buffer; returns `(pkt_type, second_body_byte)`.
async fn read_lean_mqtt_packet(
    stream: &mut TcpStream,
    first_byte: Option<u8>,
) -> Result<(u8, u8), String> {
    let hdr = match first_byte {
        Some(b) => b,
        None => {
            let mut b = [0u8; 1];
            stream
                .read_exact(&mut b)
                .await
                .map_err(|e| format!("read hdr: {e}"))?;
            b[0]
        }
    };
    let mut rem_len: usize = 0;
    let mut mult: usize = 1;
    for _ in 0..4 {
        let mut b = [0u8; 1];
        stream
            .read_exact(&mut b)
            .await
            .map_err(|e| format!("read varint: {e}"))?;
        rem_len += ((b[0] & 0x7F) as usize) * mult;
        if (b[0] & 0x80) == 0 {
            break;
        }
        mult *= 128;
    }
    let mut second_byte = 0u8;
    let mut seen = 0usize;
    let mut left = rem_len;
    let mut scratch = [0u8; 256];
    while left > 0 {
        let n = left.min(scratch.len());
        stream
            .read_exact(&mut scratch[..n])
            .await
            .map_err(|e| format!("read body: {e}"))?;
        if seen <= 1 && seen + n > 1 {
            second_byte = scratch[1 - seen];
        }
        seen += n;
        left -= n;
    }
    Ok((hdr & 0xF0, second_byte))
}

fn encode_v5_bytes(pkt: &Packet) -> Bytes {
    let mut buf = BytesMut::with_capacity(128);
    encode_packet_with_policy(ProtocolVersion::V5, pkt, true, None, &mut buf)
        .expect("encode v5 packet");
    buf.freeze()
}

struct ScaleSuiteConfig<'a> {
    brokers: &'a str,
    health_addrs: &'a str,
    clients: usize,
    ramp_concurrency: usize,
    session_expiry_secs: u32,
    fanout_msgs: usize,
    reconnect_wave: usize,
    qos1_duration_secs: u64,
}

async fn run_scale_suite(cfg: ScaleSuiteConfig<'_>) {
    let ScaleSuiteConfig {
        brokers,
        health_addrs,
        clients,
        ramp_concurrency,
        session_expiry_secs,
        fanout_msgs,
        reconnect_wave,
        qos1_duration_secs,
    } = cfg;
    let addrs: Vec<SocketAddr> = brokers
        .split(',')
        .map(|s| s.trim().parse().expect("valid broker SocketAddr"))
        .collect();
    assert!(!addrs.is_empty());

    println!(
        "=== High-Scale Zero-SQL MQTT Cluster Benchmark (B8-B11: {clients} concurrent clients) ==="
    );
    println!(
        "Brokers: {} ({addrs:?}) | ramp_conc={ramp_concurrency} | session_expiry={session_expiry_secs}s | fanout_msgs={fanout_msgs} | reconnect_wave={reconnect_wave}",
        addrs.len()
    );
    println!();

    // Pre-encode 100 shard SUBSCRIBE packets (each subscribes to `fleet/broadcast/all` + `fleet/shard/{s}`).
    let sub_packets: Arc<Vec<Bytes>> = Arc::new(
        (0..100usize)
            .map(|s| {
                encode_v5_bytes(&Packet::Subscribe(SubscribePacket {
                    packet_id: 1,
                    subscription_identifier: None,
                    filters: vec![
                        SubscribeFilter {
                            filter: "fleet/broadcast/all".into(),
                            max_qos: QoS::AtMostOnce,
                            no_local: false,
                            retain_as_published: false,
                            retain_handling: 2,
                        },
                        SubscribeFilter {
                            filter: format!("fleet/shard/{s:02}"),
                            max_qos: QoS::AtMostOnce,
                            no_local: false,
                            retain_as_published: false,
                            retain_handling: 2,
                        },
                    ],
                }))
            })
            .collect(),
    );

    let (phase_tx, phase_rx) = tokio::sync::watch::channel(ScalePhase::Hold);
    let ramp_sem = Arc::new(tokio::sync::Semaphore::new(ramp_concurrency));
    let connected_ok = Arc::new(AtomicUsize::new(0));
    let connect_errs = Arc::new(AtomicUsize::new(0));
    let fanout_rx = Arc::new(AtomicUsize::new(0));
    let ping_done = Arc::new(AtomicUsize::new(0));
    let reconn_ok = Arc::new(AtomicUsize::new(0));
    let reconn_errs = Arc::new(AtomicUsize::new(0));

    let ramp_hist = Arc::new(std::sync::Mutex::new(Histogram::<u64>::new(3).unwrap()));
    let ping_hist = Arc::new(std::sync::Mutex::new(Histogram::<u64>::new(3).unwrap()));
    let reconn_hist = Arc::new(std::sync::Mutex::new(Histogram::<u64>::new(3).unwrap()));

    let ping_stride = (clients / 1000).max(1);
    let ping_target = clients.div_ceil(ping_stride);

    // ── B8: Ramp up `clients` live MQTT v5 connections + 2 subscriptions each across all brokers ──
    let b8_t0 = Instant::now();
    let mut handles = Vec::with_capacity(clients);
    let addrs_arc = Arc::new(addrs.clone());

    for i in 0..clients {
        let sem = Arc::clone(&ramp_sem);
        let addrs_c = Arc::clone(&addrs_arc);
        let subs_c = Arc::clone(&sub_packets);
        let mut rx = phase_rx.clone();
        let conn_ok_c = Arc::clone(&connected_ok);
        let conn_err_c = Arc::clone(&connect_errs);
        let fan_rx_c = Arc::clone(&fanout_rx);
        let ping_done_c = Arc::clone(&ping_done);
        let reconn_ok_c = Arc::clone(&reconn_ok);
        let reconn_err_c = Arc::clone(&reconn_errs);
        let ramp_h = Arc::clone(&ramp_hist);
        let ping_h = Arc::clone(&ping_hist);
        let reconn_h = Arc::clone(&reconn_hist);
        let is_pinger = i % ping_stride == 0;
        let in_wave = i < reconnect_wave;

        handles.push(tokio::spawn(async move {
            let permit = sem.clone().acquire_owned().await.unwrap();
            let addr = addrs_c[i % addrs_c.len()];
            // Leading hex nibble distributes ClientIDs evenly across NS_SESSION ranges (0..4, 4..8, 8..c, c..).
            let cid = format!("{:x}-scale-{i:06}", i % 16);
            let st = Instant::now();
            let res: Result<TcpStream, String> = async {
                let mut stream =
                    tokio::time::timeout(Duration::from_secs(15), TcpStream::connect(addr))
                        .await
                        .map_err(|_| "tcp timeout".to_string())?
                        .map_err(|e| format!("tcp: {e}"))?;
                let _ = stream.set_nodelay(true);
                let mut cpkt = connect_v5(cid.clone(), true, session_expiry_secs);
                cpkt.keep_alive = 300;
                let cbytes = encode_v5_bytes(&Packet::Connect(cpkt));
                stream
                    .write_all(&cbytes)
                    .await
                    .map_err(|e| format!("write connect: {e}"))?;
                let (pt, rc) =
                    tokio::time::timeout(Duration::from_secs(20), read_lean_mqtt_packet(&mut stream, None))
                        .await
                        .map_err(|_| "connack timeout".to_string())??;
                if pt != 0x20 || rc != 0 {
                    return Err(format!("bad connack pt={pt:#x} rc={rc:#x}"));
                }
                stream
                    .write_all(&subs_c[i % 100])
                    .await
                    .map_err(|e| format!("write sub: {e}"))?;
                let (spt, _) =
                    tokio::time::timeout(Duration::from_secs(20), read_lean_mqtt_packet(&mut stream, None))
                        .await
                        .map_err(|_| "suback timeout".to_string())??;
                if spt != 0x90 {
                    return Err(format!("bad suback pt={spt:#x}"));
                }
                Ok(stream)
            }
            .await;
            drop(permit);

            let mut stream = match res {
                Ok(s) => {
                    let us = st.elapsed().as_micros().max(1) as u64;
                    let _ = ramp_h.lock().unwrap().record(us);
                    conn_ok_c.fetch_add(1, Ordering::Relaxed);
                    s
                }
                Err(e) => {
                    if conn_err_c.fetch_add(1, Ordering::Relaxed) < 5 {
                        eprintln!("  [B8 err client {i}] {e}");
                    }
                    return;
                }
            };

            let mut ping_sent_at: Option<Instant> = None;
            let mut one_byte = [0u8; 1];

            loop {
                tokio::select! {
                    r = stream.read(&mut one_byte) => {
                        match r {
                            Ok(0) | Err(_) => break,
                            Ok(_) => {
                                match read_lean_mqtt_packet(&mut stream, Some(one_byte[0])).await {
                                    Ok((0x30, _)) => {
                                        fan_rx_c.fetch_add(1, Ordering::Relaxed);
                                    }
                                    Ok((0xD0, _)) => {
                                        if let Some(pt0) = ping_sent_at.take() {
                                            let us = pt0.elapsed().as_micros().max(1) as u64;
                                            let _ = ping_h.lock().unwrap().record(us);
                                            ping_done_c.fetch_add(1, Ordering::Relaxed);
                                        }
                                    }
                                    Ok(_) => {}
                                    Err(_) => break,
                                }
                            }
                        }
                    }
                    changed = rx.changed() => {
                        if changed.is_err() {
                            break;
                        }
                        let phase = *rx.borrow_and_update();
                        match phase {
                            ScalePhase::Hold => {}
                            ScalePhase::Ping => {
                                if is_pinger {
                                    ping_sent_at = Some(Instant::now());
                                    let _ = stream.write_all(&[0xC0, 0x00]).await;
                                }
                            }
                            ScalePhase::ReconnectWave => {
                                if in_wave {
                                    // Drop old socket abruptly and reconnect to the NEXT broker!
                                    drop(stream);
                                    let permit = sem.clone().acquire_owned().await.unwrap();
                                    let next_addr = addrs_c[(i + 1) % addrs_c.len()];
                                    let rt0 = Instant::now();
                                    let rres: Result<TcpStream, String> = async {
                                        let mut ns = tokio::time::timeout(
                                            Duration::from_secs(15),
                                            TcpStream::connect(next_addr),
                                        )
                                        .await
                                        .map_err(|_| "reconn tcp timeout".to_string())?
                                        .map_err(|e| format!("reconn tcp: {e}"))?;
                                        let _ = ns.set_nodelay(true);
                                        let mut cpkt = connect_v5(
                                            cid.clone(),
                                            session_expiry_secs == 0,
                                            session_expiry_secs,
                                        );
                                        cpkt.keep_alive = 300;
                                        let cbytes = encode_v5_bytes(&Packet::Connect(cpkt));
                                        ns.write_all(&cbytes)
                                            .await
                                            .map_err(|e| format!("reconn write: {e}"))?;
                                        let (pt, rc) = tokio::time::timeout(
                                            Duration::from_secs(20),
                                            read_lean_mqtt_packet(&mut ns, None),
                                        )
                                        .await
                                        .map_err(|_| "reconn connack timeout".to_string())??;
                                        if pt != 0x20 || rc != 0 {
                                            return Err(format!("reconn bad connack pt={pt:#x} rc={rc:#x}"));
                                        }
                                        Ok(ns)
                                    }
                                    .await;
                                    drop(permit);
                                    match rres {
                                        Ok(ns) => {
                                            let us = rt0.elapsed().as_micros().max(1) as u64;
                                            let _ = reconn_h.lock().unwrap().record(us);
                                            reconn_ok_c.fetch_add(1, Ordering::Relaxed);
                                            stream = ns;
                                        }
                                        Err(e) => {
                                            if reconn_err_c.fetch_add(1, Ordering::Relaxed) < 5 {
                                                eprintln!("  [B11 err client {i}] {e}");
                                            }
                                            break;
                                        }
                                    }
                                }
                            }
                            ScalePhase::Shutdown => {
                                let _ = stream.write_all(&[0xE0, 0x00]).await;
                                break;
                            }
                        }
                    }
                }
            }
        }));
    }

    // Wait for all `clients` connections to finish ramp-up.
    let ramp_deadline = Instant::now() + Duration::from_secs(300);
    while connected_ok.load(Ordering::Relaxed) + connect_errs.load(Ordering::Relaxed) < clients {
        if Instant::now() > ramp_deadline {
            eprintln!(
                "  [B8] ramp timeout: ok={} err={}",
                connected_ok.load(Ordering::Relaxed),
                connect_errs.load(Ordering::Relaxed)
            );
            break;
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    let b8_elapsed = b8_t0.elapsed();
    let live_clients = connected_ok.load(Ordering::Relaxed);
    let b8_errs = connect_errs.load(Ordering::Relaxed);
    print_row(
        &format!("B8: {clients}-client CONNECT+2 SUB ramp"),
        live_clients,
        0,
        b8_errs,
        b8_elapsed,
        &ramp_hist.lock().unwrap(),
    );

    // Give BrokerMesh 500 ms to settle route deltas across all brokers.
    tokio::time::sleep(Duration::from_millis(500)).await;

    // ── B9a: Sampled PINGREQ->PINGRESP latency while all `live_clients` are connected ──
    let p_t0 = Instant::now();
    let _ = phase_tx.send(ScalePhase::Ping);
    let ping_deadline = Instant::now() + Duration::from_secs(15);
    while ping_done.load(Ordering::Relaxed) < ping_target && Instant::now() < ping_deadline {
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    let p_done = ping_done.load(Ordering::Relaxed);
    print_row(
        &format!("B9a: PINGREQ->PINGRESP under {live_clients} live conns"),
        p_done,
        0,
        ping_target.saturating_sub(p_done),
        p_t0.elapsed(),
        &ping_hist.lock().unwrap(),
    );

    // ── B9b: 32-worker persistent QoS 1 publishing while `live_clients` stay connected ──
    {
        let workers = 32usize;
        let deadline = Instant::now() + Duration::from_secs(qos1_duration_secs);
        let payload = Bytes::from(vec![b'q'; 1024]);
        let mut set = tokio::task::JoinSet::new();
        let t0 = Instant::now();
        for w in 0..workers {
            let addr = addrs[w % addrs.len()];
            let p = payload.clone();
            set.spawn(async move {
                let cid = format!("b9-qos1-w{w:02}");
                let (mut cli, rc, _) =
                    MqttClient::connect(addr, connect_v5(cid, true, 3600)).await?;
                if rc != 0 {
                    return Err(format!("CONNACK rc={rc:#x}"));
                }
                let mut hist = Histogram::<u64>::new(3).unwrap();
                let mut ops = 0usize;
                let mut errs = 0usize;
                let mut pid = 1u16;
                let topic = format!("bench/b9/w{}", w % 8);
                while Instant::now() < deadline {
                    let st = Instant::now();
                    if cli
                        .send(&Packet::Publish(PublishPacket {
                            dup: false,
                            qos: QoS::AtLeastOnce,
                            retain: false,
                            topic: topic.clone(),
                            packet_id: Some(pid),
                            payload: p.clone(),
                            properties: PublishProperties::default(),
                        }))
                        .await
                        .is_err()
                    {
                        errs += 1;
                        break;
                    }
                    if matches!(
                        cli.recv_timeout(Duration::from_secs(10)).await,
                        Ok(Packet::PubAck(a)) if a.reason_code < 0x80
                    ) {
                        ops += 1;
                        hist.record(st.elapsed().as_micros().max(1) as u64).unwrap();
                    } else {
                        errs += 1;
                        break;
                    }
                    pid = if pid == u16::MAX { 1 } else { pid + 1 };
                }
                let _ = cli
                    .send(&Packet::Disconnect(DisconnectPacket {
                        reason_code: reason::NORMAL_DISCONNECTION,
                        session_expiry_interval: Some(0),
                        ..Default::default()
                    }))
                    .await;
                Ok::<_, String>((ops, errs, hist))
            });
        }
        let mut total_ops = 0usize;
        let mut total_errs = 0usize;
        let mut merged = Histogram::<u64>::new(3).unwrap();
        while let Some(res) = set.join_next().await {
            match res.unwrap() {
                Ok((ops, errs, h)) => {
                    total_ops += ops;
                    total_errs += errs;
                    merged.add(&h).unwrap();
                }
                Err(e) => {
                    if total_errs < 5 {
                        eprintln!("  [B9b err] {e}");
                    }
                    total_errs += 1;
                }
            }
        }
        print_row(
            &format!("B9b: QoS 1 32w (1 KiB) under {live_clients} conns"),
            total_ops,
            total_ops * 1024,
            total_errs,
            t0.elapsed(),
            &merged,
        );
    }

    // ── B10a: `1 -> live_clients` Cross-broker broadcast fan-out (`fleet/broadcast/all`, 128 B) ──
    if fanout_msgs > 0 && live_clients > 0 {
        let (mut pub_cli, rc, _) =
            MqttClient::connect(addrs[0], connect_v5("b10-broadcaster".into(), true, 0))
                .await
                .unwrap();
        assert_eq!(rc, 0);
        let payload = Bytes::from(vec![b'b'; 128]);
        let mut b10_hist = Histogram::<u64>::new(3).unwrap();
        let mut total_delivered = 0usize;
        let b10_t0 = Instant::now();

        for m in 0..fanout_msgs {
            let before = fanout_rx.load(Ordering::Relaxed);
            let target = before + live_clients;
            let mt0 = Instant::now();
            pub_cli
                .send(&Packet::Publish(PublishPacket {
                    dup: false,
                    qos: QoS::AtMostOnce,
                    retain: false,
                    topic: "fleet/broadcast/all".into(),
                    packet_id: None,
                    payload: payload.clone(),
                    properties: PublishProperties::default(),
                }))
                .await
                .unwrap();
            let dl = Instant::now() + Duration::from_secs(30);
            while fanout_rx.load(Ordering::Relaxed) < target && Instant::now() < dl {
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
            let got = fanout_rx.load(Ordering::Relaxed) - before;
            total_delivered += got;
            let ms_us = mt0.elapsed().as_micros().max(1) as u64;
            let _ = b10_hist.record(ms_us);
            println!(
                "    B10a broadcast #{}: delivered {got}/{live_clients} across {} brokers in {:.2}ms ({:.0} deliveries/s)",
                m + 1,
                addrs.len(),
                ms_us as f64 / 1000.0,
                got as f64 / (ms_us as f64 / 1_000_000.0)
            );
        }
        print_row(
            &format!("B10a: 1->{live_clients} broadcast ({fanout_msgs} msgs, 128 B)"),
            total_delivered,
            total_delivered * 128,
            (fanout_msgs * live_clients).saturating_sub(total_delivered),
            b10_t0.elapsed(),
            &b10_hist,
        );

        // ── B10b: Targeted sharded fan-out (`fleet/shard/{00..99}`, ~live_clients/100 subs each) ──
        let before_s = fanout_rx.load(Ordering::Relaxed);
        let st0 = Instant::now();
        for s in 0..100usize {
            pub_cli
                .send(&Packet::Publish(PublishPacket {
                    dup: false,
                    qos: QoS::AtMostOnce,
                    retain: false,
                    topic: format!("fleet/shard/{s:02}"),
                    packet_id: None,
                    payload: payload.clone(),
                    properties: PublishProperties::default(),
                }))
                .await
                .unwrap();
        }
        let target_s = before_s + live_clients;
        let dl_s = Instant::now() + Duration::from_secs(30);
        while fanout_rx.load(Ordering::Relaxed) < target_s && Instant::now() < dl_s {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
        let got_s = fanout_rx.load(Ordering::Relaxed) - before_s;
        let mut sh_h = Histogram::<u64>::new(3).unwrap();
        let _ = sh_h.record(st0.elapsed().as_micros().max(1) as u64);
        print_row(
            &format!("B10b: 100-shard targeted fan-out ({live_clients} subs)"),
            got_s,
            got_s * 128,
            live_clients.saturating_sub(got_s),
            st0.elapsed(),
            &sh_h,
        );
    }

    // ── B11: Cross-broker thundering-herd reconnect wave (`reconnect_wave` simultaneous) ──
    if reconnect_wave > 0 && live_clients > 0 {
        let wt0 = Instant::now();
        let _ = phase_tx.send(ScalePhase::ReconnectWave);
        let dl = Instant::now() + Duration::from_secs(120);
        while reconn_ok.load(Ordering::Relaxed) + reconn_errs.load(Ordering::Relaxed)
            < reconnect_wave.min(live_clients)
            && Instant::now() < dl
        {
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
        let rok = reconn_ok.load(Ordering::Relaxed);
        let rerr = reconn_errs.load(Ordering::Relaxed);
        print_row(
            &format!("B11: {reconnect_wave}-client cross-broker reconnect wave"),
            rok,
            0,
            rerr,
            wt0.elapsed(),
            &reconn_hist.lock().unwrap(),
        );
    }

    // ── Scrape Prometheus metrics BEFORE disconnecting so gauges reflect peak live load ──
    if !health_addrs.is_empty() {
        println!("\n=== Per-Broker Prometheus Telemetry (at {live_clients} live connections) ===");
        for ha in health_addrs.split(',').filter(|s| !s.trim().is_empty()) {
            let body = scrape_metrics(ha.trim()).await;
            println!("--- {ha} ---");
            for line in body.lines() {
                if line.starts_with("lake_broker_mqtt_session_")
                    || line.starts_with("lake_broker_mqtt_connections")
                    || line.starts_with("lake_broker_kv_pm_refreshes_total")
                {
                    println!("  {line}");
                }
            }
        }
    }

    // Clean shutdown of all `live_clients` connections.
    let _ = phase_tx.send(ScalePhase::Shutdown);
    for h in handles {
        let _ = h.await;
    }
}
