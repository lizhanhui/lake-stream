//! Focused 3-host MQTT QoS 2 optimization profiler (`examples/mqtt_qos2_bench.rs`).
//!
//! Measures workloads specifically targeting Phase 1 & Phase 2 QoS 2 optimizations:
//! - Q1: Persistent QoS 2 sequential (`32w`, `window=1`, `expiry=3600`, 1 KiB) — P1.3 + P1.6
//! - Q2: Persistent QoS 2 pipelined (`32w`, `window=8`, `expiry=3600`, 1 KiB) — P2.2 batching
//! - Q3: Transient QoS 2 (`32w`, `window=1`, `expiry=0`, 1 KiB) — P1.4 zero-KV inbound
//! - Q4: Persistent QoS 2 E2E (`tx1 -> tx2+tx3`, `expiry=3600`, 1 KiB) — P1.2 + P1.3 + P2.1
//! - Q5: Transient QoS 2 E2E (`tx1 -> tx2+tx3`, `expiry=0`, 1 KiB) — P1.1 + P1.4
//! - Q6: Persistent Retained QoS 2 (`16w`, `expiry=3600`, 1 KiB) — P1.3 + P1.5 overlapped prepare

use std::net::SocketAddr;
use std::time::{Duration, Instant};

use bytes::{Bytes, BytesMut};
use clap::Parser;
use hdrhistogram::Histogram;
use protocol_mqtt::codec::{
    AckPacket, ConnectPacket, DisconnectPacket, MqttFrameReader, Packet, ProtocolVersion,
    PublishPacket, PublishProperties, QoS, SubscribeFilter, SubscribePacket,
    encode_packet_with_policy, reason, write_packet,
};
use tokio::io::AsyncWriteExt;
use tokio::net::TcpStream;

#[derive(Parser)]
#[command(name = "mqtt_qos2_bench")]
struct Cli {
    /// Comma-separated MQTT `host:port` endpoints.
    #[arg(long)]
    brokers: String,
    /// Duration in seconds for sustained multi-worker workloads (Q1-Q3, Q6).
    #[arg(long, default_value_t = 10)]
    duration_secs: u64,
    /// Pipelining window size for Q2.
    #[arg(long, default_value_t = 8)]
    window: usize,
}

struct MqttClient {
    stream: TcpStream,
    reader: MqttFrameReader,
}

impl MqttClient {
    async fn connect(addr: SocketAddr, pkt: ConnectPacket) -> Result<(Self, u8), String> {
        let stream = tokio::time::timeout(Duration::from_secs(10), TcpStream::connect(addr))
            .await
            .map_err(|_| format!("connect timeout to {addr}"))?
            .map_err(|e| format!("tcp connect to {addr}: {e}"))?;
        let _ = stream.set_nodelay(true);
        let mut cli = Self {
            stream,
            reader: MqttFrameReader::new(4 * 1024 * 1024),
        };
        cli.send(&Packet::Connect(pkt)).await?;
        match cli.recv_timeout(Duration::from_secs(15)).await? {
            Packet::ConnAck(a) => Ok((cli, a.reason_code)),
            other => Err(format!("expected CONNACK, got {other:?}")),
        }
    }

    async fn send(&mut self, pkt: &Packet) -> Result<(), String> {
        write_packet(&mut self.stream, ProtocolVersion::V5, pkt)
            .await
            .map_err(|e| format!("write packet: {e}"))
    }

    async fn send_many(&mut self, pkts: &[Packet]) -> Result<(), String> {
        let mut buf = BytesMut::with_capacity(pkts.len() * 128);
        for pkt in pkts {
            encode_packet_with_policy(ProtocolVersion::V5, pkt, true, None, &mut buf)
                .map_err(|e| format!("encode packet: {e:?}"))?;
        }
        self.stream
            .write_all(&buf)
            .await
            .map_err(|e| format!("write batch: {e}"))?;
        self.stream
            .flush()
            .await
            .map_err(|e| format!("flush batch: {e}"))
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

fn connect_v5(client_id: String, expiry: u32) -> ConnectPacket {
    ConnectPacket {
        version: ProtocolVersion::V5,
        client_id,
        clean_start: true,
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
        "{name:<54} | ops={ops:>7} | err={errors:>3} | {ops_sec:>8.1} ops/s | {mb_sec:>6.2} MiB/s | p50={p50:>6.2}ms p95={p95:>6.2}ms p99={p99:>6.2}ms max={max:>6.2}ms"
    );
}

async fn run_inbound_qos2(
    label: &str,
    addrs: &[SocketAddr],
    workers: usize,
    window: usize,
    expiry: u32,
    retain: bool,
    duration_secs: u64,
) {
    let deadline = Instant::now() + Duration::from_secs(duration_secs);
    let payload = Bytes::from(vec![b'q'; 1024]);
    let mut set = tokio::task::JoinSet::new();
    let t0 = Instant::now();

    for w in 0..workers {
        let addr = addrs[w % addrs.len()];
        let p = payload.clone();
        set.spawn(async move {
            let cid = format!("q2prof-e{expiry}-r{}-w{w:03}", u8::from(retain));
            let (mut cli, rc) = MqttClient::connect(addr, connect_v5(cid, expiry)).await?;
            if rc != 0 {
                return Err(format!("CONNACK rc={rc:#x}"));
            }
            let mut hist = Histogram::<u64>::new(3).unwrap();
            let mut ops = 0usize;
            let mut errs = 0usize;
            let mut pid = 1u16;

            while Instant::now() < deadline {
                let st = Instant::now();
                let mut pids = Vec::with_capacity(window);
                let mut pubs = Vec::with_capacity(window);
                for k in 0..window {
                    let topic = if retain {
                        format!("q2ret/line-{}/t-{w:02}", (ops + k) % 4)
                    } else if window > 1 {
                        format!("q2pipe/w{w}/t{}", k % 4)
                    } else {
                        format!("q2seq/w{}", w % 8)
                    };
                    pubs.push(Packet::Publish(PublishPacket {
                        dup: false,
                        qos: QoS::ExactlyOnce,
                        retain,
                        topic,
                        packet_id: Some(pid),
                        payload: p.clone(),
                        properties: PublishProperties::default(),
                    }));
                    pids.push(pid);
                    pid = if pid == u16::MAX { 1 } else { pid + 1 };
                }

                if cli.send_many(&pubs).await.is_err() {
                    errs += window;
                    break;
                }
                let mut ok = true;
                for _ in 0..window {
                    match cli.recv_timeout(Duration::from_secs(10)).await {
                        Ok(Packet::PubRec(a)) if a.reason_code < 0x80 => {}
                        _ => {
                            ok = false;
                            break;
                        }
                    }
                }
                if !ok {
                    errs += window;
                    break;
                }
                let rels: Vec<Packet> = pids
                    .iter()
                    .map(|&id| {
                        Packet::PubRel(AckPacket {
                            packet_id: id,
                            ..Default::default()
                        })
                    })
                    .collect();
                if cli.send_many(&rels).await.is_err() {
                    errs += window;
                    break;
                }
                for _ in 0..window {
                    match cli.recv_timeout(Duration::from_secs(10)).await {
                        Ok(Packet::PubComp(c)) if c.reason_code < 0x80 => {}
                        _ => {
                            ok = false;
                            break;
                        }
                    }
                }
                if ok {
                    ops += window;
                    hist.record(st.elapsed().as_micros().max(1) as u64).unwrap();
                } else {
                    errs += window;
                    break;
                }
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
                    eprintln!("  [{label} err] {e}");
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

async fn run_e2e_qos2(label: &str, addrs: &[SocketAddr], expiry: u32, count: usize) {
    let topic = format!("q2e2e/exp-{expiry}");
    let mut subs = Vec::new();
    for (i, &addr) in addrs.iter().enumerate().skip(1) {
        let (mut sub, rc) =
            MqttClient::connect(addr, connect_v5(format!("q2e2e-sub-{expiry}-{i}"), expiry))
                .await
                .unwrap();
        assert_eq!(rc, 0);
        sub.send(&Packet::Subscribe(SubscribePacket {
            packet_id: 1,
            subscription_identifier: None,
            filters: vec![SubscribeFilter {
                filter: topic.clone(),
                max_qos: QoS::ExactlyOnce,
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
    tokio::time::sleep(Duration::from_millis(250)).await;

    let (mut pub_cli, rc) =
        MqttClient::connect(addrs[0], connect_v5(format!("q2e2e-pub-{expiry}"), expiry))
            .await
            .unwrap();
    assert_eq!(rc, 0);

    let payload = Bytes::from(vec![b'e'; 1024]);
    let mut e2e_hist = Histogram::<u64>::new(3).unwrap();
    let t0 = Instant::now();

    for i in 1..=count {
        let pid = i as u16;
        let st = Instant::now();
        pub_cli
            .send(&Packet::Publish(PublishPacket {
                dup: false,
                qos: QoS::ExactlyOnce,
                retain: false,
                topic: topic.clone(),
                packet_id: Some(pid),
                payload: payload.clone(),
                properties: PublishProperties::default(),
            }))
            .await
            .unwrap();
        assert!(matches!(
            pub_cli.recv_timeout(Duration::from_secs(10)).await.unwrap(),
            Packet::PubRec(a) if a.reason_code < 0x80
        ));
        pub_cli
            .send(&Packet::PubRel(AckPacket {
                packet_id: pid,
                ..Default::default()
            }))
            .await
            .unwrap();
        assert!(matches!(
            pub_cli.recv_timeout(Duration::from_secs(10)).await.unwrap(),
            Packet::PubComp(a) if a.reason_code < 0x80
        ));

        for sub in &mut subs {
            let spid = match sub.recv_timeout(Duration::from_secs(10)).await.unwrap() {
                Packet::Publish(p) => p.packet_id.unwrap(),
                other => panic!("E2E sub expected PUBLISH, got {other:?}"),
            };
            sub.send(&Packet::PubRec(AckPacket {
                packet_id: spid,
                ..Default::default()
            }))
            .await
            .unwrap();
            assert!(matches!(
                sub.recv_timeout(Duration::from_secs(10)).await.unwrap(),
                Packet::PubRel(a) if a.packet_id == spid
            ));
            sub.send(&Packet::PubComp(AckPacket {
                packet_id: spid,
                ..Default::default()
            }))
            .await
            .unwrap();
        }
        e2e_hist
            .record(st.elapsed().as_micros().max(1) as u64)
            .unwrap();
    }
    print_row(label, count, count * 1024, 0, t0.elapsed(), &e2e_hist);
}

#[tokio::main(flavor = "multi_thread", worker_threads = 16)]
async fn main() {
    let cli = Cli::parse();
    let addrs: Vec<SocketAddr> = cli
        .brokers
        .split(',')
        .map(|s| s.trim().parse().expect("valid SocketAddr"))
        .collect();
    assert!(addrs.len() >= 2, "need at least 2 broker endpoints");

    println!("=== Focused 3-Host MQTT QoS 2 Optimization Profiler ===");
    println!(
        "Brokers: {addrs:?} | duration={}s | pipeline_window={}",
        cli.duration_secs, cli.window
    );
    println!();

    run_inbound_qos2(
        "Q1: Persistent QoS 2 sequential (32w, w=1, 1 KiB)",
        &addrs,
        32,
        1,
        3600,
        false,
        cli.duration_secs,
    )
    .await;
    run_inbound_qos2(
        &format!(
            "Q2: Persistent QoS 2 pipelined (32w, w={}, 1 KiB)",
            cli.window
        ),
        &addrs,
        32,
        cli.window,
        3600,
        false,
        cli.duration_secs,
    )
    .await;
    run_inbound_qos2(
        "Q3: Transient QoS 2 inbound (32w, exp=0, 1 KiB)",
        &addrs,
        32,
        1,
        0,
        false,
        cli.duration_secs,
    )
    .await;
    run_e2e_qos2(
        "Q4: Persistent QoS 2 E2E (tx1->tx2+tx3, 1 KiB)",
        &addrs,
        3600,
        200,
    )
    .await;
    run_e2e_qos2(
        "Q5: Transient QoS 2 E2E (tx1->tx2+tx3, 1 KiB)",
        &addrs,
        0,
        200,
    )
    .await;
    run_inbound_qos2(
        "Q6: Persistent Retained QoS 2 (16w, exp=3600, 1 KiB)",
        &addrs,
        16,
        1,
        3600,
        true,
        cli.duration_secs.min(8),
    )
    .await;
}
