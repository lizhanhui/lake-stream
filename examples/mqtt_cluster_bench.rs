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
use bytes::Bytes;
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
    WillMessage, reason, write_packet,
};
use protocol_mqtt::index_store::NS_INDEX;
use protocol_mqtt::retained::NS_NORMAL;
use protocol_mqtt::session_store::NS_SESSION;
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
            assert_eq!(parsed_servers.len(), 3, "expected 3 servers");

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
            // 6 ranges covering NS 1..=6 balanced evenly across 3 hosts (2 ranges per host):
            //   R1 (tx1): -inf .. (NS_NORMAL, "m")
            //   R2 (tx2): (NS_NORMAL, "m") .. (NS_SESSION, "")      [upper retained + NS_SYSTEM + NS_WILL]
            //   R3 (tx3): (NS_SESSION, "") .. (NS_SESSION, "h")
            //   R4 (tx1): (NS_SESSION, "h") .. (NS_SESSION, "q")
            //   R5 (tx2): (NS_SESSION, "q") .. (NS_INDEX, "")       [upper sessions + NS_SHARE_CURSOR]
            //   R6 (tx3): (NS_INDEX, "") .. +inf                    [NS_INDEX discovery & wake queues]
            pm_exec(
                &pm_addr,
                &managers,
                Change::Bootstrap {
                    table: TableId(1),
                    partitions: vec![
                        spec(1, None, Some(PartitionKey::new(NS_NORMAL, "m"))),
                        spec(
                            2,
                            Some(PartitionKey::new(NS_NORMAL, "m")),
                            Some(PartitionKey::new(NS_SESSION, "")),
                        ),
                        spec(
                            3,
                            Some(PartitionKey::new(NS_SESSION, "")),
                            Some(PartitionKey::new(NS_SESSION, "h")),
                        ),
                        spec(
                            4,
                            Some(PartitionKey::new(NS_SESSION, "h")),
                            Some(PartitionKey::new(NS_SESSION, "q")),
                        ),
                        spec(
                            5,
                            Some(PartitionKey::new(NS_SESSION, "q")),
                            Some(PartitionKey::new(NS_INDEX, "")),
                        ),
                        spec(6, Some(PartitionKey::new(NS_INDEX, "")), None),
                    ],
                },
            )
            .await;

            for srv in &parsed_servers {
                pm_exec(&pm_addr, &managers, Change::Register(srv.clone())).await;
            }
            for (pid, s_idx) in [(1, 0), (2, 1), (3, 2), (4, 0), (5, 1), (6, 2)] {
                let srv = &parsed_servers[s_idx];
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
                "Bootstrapped 6-range MQTT TableId(1) (NS 1..=6) across 3 PS hosts successfully."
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

            // ── B5: `$share/workers/jobs/#` 6-consumer (2/broker) balanced QoS 1 delivery (M6b) ──
            {
                let expected = 600usize;
                let received = Arc::new(AtomicUsize::new(0));
                let mut consumer_tasks = Vec::new();
                for c in 0..6usize {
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
                    "B5: $share QoS 1 6-consumer (NS_SHARE_CURSOR)",
                    expected,
                    expected * 1024,
                    0,
                    t0.elapsed(),
                    &hist,
                );
                println!("    $share per-consumer deliveries across 3 brokers: {per_consumer:?}");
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
    }
}
