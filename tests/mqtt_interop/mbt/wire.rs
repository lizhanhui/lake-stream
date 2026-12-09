//! Low-level raw TCP MQTT wire client and per-slot connection state for the MBT harness.

use std::collections::{HashMap, VecDeque};
use std::net::SocketAddr;
use std::time::Duration;

use protocol_mqtt::codec::{
    AckPacket, MqttFrameReader, Packet, ProtocolVersion, PublishPacket, QoS, reason, write_packet,
};
use tokio::net::TcpStream;

use super::model::{ModelSession, ModelWill};

pub(super) struct WireClient {
    stream: TcpStream,
    reader: MqttFrameReader,
    pub(super) version: ProtocolVersion,
    next_pid: u16,
    pending: VecDeque<Packet>,
}

impl WireClient {
    pub(super) async fn connect(addr: SocketAddr, version: ProtocolVersion) -> Self {
        let stream = TcpStream::connect(addr).await.expect("connect mqtt tcp");
        stream.set_nodelay(true).unwrap();
        Self {
            stream,
            reader: MqttFrameReader::new(16 * 1024 * 1024),
            version,
            next_pid: 1,
            pending: VecDeque::new(),
        }
    }

    pub(super) fn alloc_pid(&mut self) -> u16 {
        let pid = self.next_pid;
        self.next_pid = if pid == u16::MAX { 1 } else { pid + 1 };
        pid
    }

    pub(super) async fn send(&mut self, pkt: &Packet) {
        write_packet(&mut self.stream, self.version, pkt)
            .await
            .expect("write mqtt packet");
    }

    async fn recv_raw(&mut self, timeout: Duration) -> Option<Packet> {
        let deadline = tokio::time::Instant::now() + timeout;
        loop {
            if let Some(pkt) = self
                .reader
                .try_decode(Some(self.version))
                .expect("decode mqtt packet")
            {
                return Some(pkt);
            }
            let rem = deadline.saturating_duration_since(tokio::time::Instant::now());
            if rem.is_zero() {
                return None;
            }
            match tokio::time::timeout(rem, self.reader.read_more(&mut self.stream)).await {
                Ok(Ok(0)) => return None,
                Ok(Ok(_)) => {}
                Ok(Err(_)) | Err(_) => return None,
            }
        }
    }

    pub(super) async fn recv(&mut self, timeout: Duration) -> Option<Packet> {
        if let Some(pkt) = self.pending.pop_front() {
            return Some(pkt);
        }
        self.recv_raw(timeout).await
    }

    /// Complete the client side of an inbound QoS 1/2 delivery so broker inflight/cursors advance,
    /// buffering any interleaved packets (e.g. `PUBCOMP` for a concurrent outbound QoS 2 publish).
    pub(super) async fn ack_inbound_publish(&mut self, p: &PublishPacket) {
        match p.qos {
            QoS::AtMostOnce => {}
            QoS::AtLeastOnce => {
                let pid = p.packet_id.expect("QoS 1 publish must carry packet_id");
                self.send(&Packet::PubAck(AckPacket {
                    packet_id: pid,
                    reason_code: reason::SUCCESS,
                    reason_string: None,
                }))
                .await;
            }
            QoS::ExactlyOnce => {
                let pid = p.packet_id.expect("QoS 2 publish must carry packet_id");
                self.send(&Packet::PubRec(AckPacket {
                    packet_id: pid,
                    reason_code: reason::SUCCESS,
                    reason_string: None,
                }))
                .await;
                let deadline = tokio::time::Instant::now() + Duration::from_secs(3);
                loop {
                    let rem = deadline.saturating_duration_since(tokio::time::Instant::now());
                    if rem.is_zero() {
                        panic!("timed out waiting for PUBREL for pid {pid}");
                    }
                    match self.recv_raw(rem).await {
                        Some(Packet::PubRel(rel)) if rel.packet_id == pid => break,
                        Some(other) => self.pending.push_back(other),
                        None => panic!("connection closed waiting for PUBREL for pid {pid}"),
                    }
                }
                self.send(&Packet::PubComp(AckPacket {
                    packet_id: pid,
                    reason_code: reason::SUCCESS,
                    reason_string: None,
                }))
                .await;
            }
        }
    }
}

pub(super) struct LiveClient {
    pub(super) wire: WireClient,
    pub(super) session_expiry: u32,
    pub(super) will: Option<ModelWill>,
    pub(super) inbound_aliases: HashMap<u16, String>,
}

pub(super) struct ClientSlot {
    pub(super) client_id: String,
    pub(super) live: Option<LiveClient>,
    pub(super) session: Option<ModelSession>,
}

/// Receive packets until a specific control packet arrives (or timeout), buffering any
/// interleaved `PUBLISH` packets (for example self-delivery before `PUBACK`).
pub(super) async fn recv_until_control<F>(
    live: &mut LiveClient,
    timeout: Duration,
    mut pred: F,
) -> Result<(Packet, Vec<PublishPacket>), String>
where
    F: FnMut(&Packet) -> bool,
{
    let mut buffered_publishes = Vec::new();
    let deadline = tokio::time::Instant::now() + timeout;
    loop {
        let rem = deadline.saturating_duration_since(tokio::time::Instant::now());
        if rem.is_zero() {
            return Err(format!(
                "timed out waiting for control packet (buffered {} publishes)",
                buffered_publishes.len()
            ));
        }
        let Some(pkt) = live.wire.recv(rem).await else {
            return Err(format!(
                "connection closed/timed out waiting for control packet (buffered {} publishes)",
                buffered_publishes.len()
            ));
        };
        if pred(&pkt) {
            return Ok((pkt, buffered_publishes));
        }
        if let Packet::Publish(p) = pkt {
            live.wire.ack_inbound_publish(&p).await;
            buffered_publishes.push(p);
        } else {
            return Err(format!("unexpected control packet: {pkt:?}"));
        }
    }
}
