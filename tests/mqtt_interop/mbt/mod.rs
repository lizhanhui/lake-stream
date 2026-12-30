//! Deterministic, seeded Rust Model-Based Testing (MBT) state-machine suite for MQTT 3.1.1 & 5.0.
//!
//! Inspired by Ian Craggs's `paho.mqtt.testing/interoperability/mbt` framework, this module
//! drives `lake-broker` over real TCP connections with randomized but reproducible sequences of
//! multi-client MQTT operations and asserts every response, delivery, retained message, Will,
//! Topic Alias, Subscription Identifier, `$share` routing, takeover, offline replay, and
//! normative error against an independent reference broker model.
//!
//! Override seeds via `MQTT_MBT_SEED=<u64>` to replay or fuzz a specific seed.

mod fanout;
mod model;
mod pubsub_steps;
mod session_steps;
mod will;
mod wire;

use std::collections::BTreeMap;
use std::net::SocketAddr;
use std::time::{Duration, Instant};

use protocol_mqtt::codec::{DisconnectPacket, Packet, ProtocolVersion, QoS, reason};
use protocol_mqtt::store::MqttStateStore;

use crate::InteropCluster;
use model::{CLIENT_IDS, RetainedEntry, Rng};
use wire::ClientSlot;

struct MbtHarness {
    seed: u64,
    rng: Rng,
    started: Instant,
    broker_addrs: Vec<SocketAddr>,
    stores: Vec<MqttStateStore>,
    slots: Vec<ClientSlot>,
    retained: BTreeMap<String, RetainedEntry>,
    seq: u64,
    trace: Vec<String>,
}

impl MbtHarness {
    fn new(seed: u64, broker_addrs: Vec<SocketAddr>) -> Self {
        Self::with_stores(seed, broker_addrs, Vec::new())
    }

    fn with_stores(seed: u64, broker_addrs: Vec<SocketAddr>, stores: Vec<MqttStateStore>) -> Self {
        let slots = CLIENT_IDS
            .iter()
            .map(|id| ClientSlot {
                client_id: (*id).to_string(),
                live: None,
                session: None,
            })
            .collect();
        Self {
            seed,
            rng: Rng::new(seed),
            started: Instant::now(),
            broker_addrs,
            stores,
            slots,
            retained: BTreeMap::new(),
            seq: 1,
            trace: Vec::new(),
        }
    }

    fn next_seq(&mut self) -> u64 {
        let s = self.seq;
        self.seq += 1;
        s
    }

    fn fail(&self, msg: impl std::fmt::Display) -> ! {
        panic!(
            "MQTT MBT invariant violation (seed={}): {msg}\n--- Action Trace ({} steps) ---\n{}",
            self.seed,
            self.trace.len(),
            self.trace.join("\n")
        );
    }

    fn log_step(&mut self, step: usize, desc: String) {
        self.trace.push(format!("[step {step:03}] {desc}"));
    }

    fn random_qos(&mut self) -> QoS {
        match self.rng.usize(3) {
            0 => QoS::AtMostOnce,
            1 => QoS::AtLeastOnce,
            _ => QoS::ExactlyOnce,
        }
    }

    fn random_version(&mut self) -> ProtocolVersion {
        if self.rng.usize(4) == 0 {
            ProtocolVersion::V311
        } else {
            ProtocolVersion::V5
        }
    }

    fn random_broker_idx(&mut self) -> usize {
        self.rng.usize(self.broker_addrs.len())
    }

    async fn run_steps(&mut self, num_steps: usize) {
        // Bootstrap: connect 2 clients so early steps immediately exercise fanout & state transitions.
        self.step_connect(0, 0).await;
        self.step_connect(1, 1).await;

        for step in 2..num_steps {
            let live_indices: Vec<usize> = self
                .slots
                .iter()
                .enumerate()
                .filter_map(|(i, s)| s.live.is_some().then_some(i))
                .collect();
            let offline_indices: Vec<usize> = self
                .slots
                .iter()
                .enumerate()
                .filter_map(|(i, s)| s.live.is_none().then_some(i))
                .collect();

            if live_indices.is_empty() {
                let idx = *self.rng.choose(&offline_indices);
                self.step_connect(step, idx).await;
                continue;
            }

            let roll = self.rng.usize(100);
            match roll {
                0..16 if !offline_indices.is_empty() => {
                    let idx = *self.rng.choose(&offline_indices);
                    self.step_connect(step, idx).await;
                }
                16..22 => {
                    // Live same-ClientID takeover!
                    let idx = *self.rng.choose(&live_indices);
                    self.step_connect(step, idx).await;
                }
                22..44 => {
                    let idx = *self.rng.choose(&live_indices);
                    self.step_subscribe(step, idx).await;
                }
                44..54 => {
                    let idx = *self.rng.choose(&live_indices);
                    self.step_unsubscribe(step, idx).await;
                }
                54..80 => {
                    let idx = *self.rng.choose(&live_indices);
                    self.step_publish(step, idx).await;
                }
                80..87 => {
                    let idx = *self.rng.choose(&live_indices);
                    self.step_disconnect(step, idx, false).await;
                }
                87..94 => {
                    let idx = *self.rng.choose(&live_indices);
                    self.step_disconnect(step, idx, true).await;
                }
                94..97 => {
                    let idx = *self.rng.choose(&live_indices);
                    self.step_ping(step, idx).await;
                }
                _ => {
                    self.step_negative_probe(step).await;
                }
            }
        }

        // Clean teardown of any remaining live sessions.
        for slot in &mut self.slots {
            if let Some(mut live) = slot.live.take() {
                live.wire
                    .send(&Packet::Disconnect(DisconnectPacket {
                        reason_code: reason::NORMAL_DISCONNECTION,
                        session_expiry_interval: (live.wire.version == ProtocolVersion::V5
                            && live.session_expiry > 0)
                            .then_some(0),
                        ..Default::default()
                    }))
                    .await;
            }
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
}

fn select_seeds(defaults: &[u64]) -> Vec<u64> {
    if let Ok(raw) = std::env::var("MQTT_MBT_SEED")
        && let Ok(parsed) = raw.trim().parse::<u64>()
    {
        return vec![parsed];
    }
    defaults.to_vec()
}

pub(crate) async fn run_single_broker_suite() {
    let seeds = select_seeds(&[0xA11C_E001, 0xB0B0_2026, 0xCAFE_5005, 0xD00D_3110]);
    for seed in seeds {
        let cluster = InteropCluster::start(1, |_| {}, None).await;
        let addrs = vec![cluster.broker(0).mqtt_addr()];
        let stores = vec![cluster.broker(0).mqtt.state_store().clone()];
        let mut harness = MbtHarness::with_stores(seed, addrs, stores);
        harness.run_steps(60).await;
        println!(
            "[mqtt-mbt] single-broker seed={seed:#x} PASSED ({} steps)",
            harness.trace.len()
        );
        cluster.stop().await;
    }
}

pub(crate) async fn run_multi_broker_suite() {
    let seeds = select_seeds(&[0xC105_7E01, 0xC105_7E02, 0xC105_7E03]);
    for seed in seeds {
        let cluster = InteropCluster::start(2, |_| {}, None).await;
        let addrs = vec![cluster.broker(0).mqtt_addr(), cluster.broker(1).mqtt_addr()];
        let stores = vec![
            cluster.broker(0).mqtt.state_store().clone(),
            cluster.broker(1).mqtt.state_store().clone(),
        ];
        let mut harness = MbtHarness::with_stores(seed, addrs, stores);
        harness.run_steps(50).await;
        println!(
            "[mqtt-mbt] multi-broker seed={seed:#x} PASSED ({} steps)",
            harness.trace.len()
        );
        cluster.stop().await;
    }
}
