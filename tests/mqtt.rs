//! Unified multi-protocol MQTT 3.1.1 / 5.0 + Kafka integration tests.
//!
//! Spins up an in-process LakeStream cluster (`StreamManager` + 2 `ExtentNode`s with `RF=2`)
//! and 2 stateless unified `broker` pods (Kafka + MQTT + `BrokerMesh` sharing MySQL/OceanBase),
//! exercising real `rumqttc` v3.1.1 / v5.0 clients alongside Kafka `Produce` / `Fetch` clients.

mod support;

#[path = "mqtt/helpers.rs"]
mod helpers;

#[path = "mqtt/unified_and_failover.rs"]
mod unified_and_failover;

#[path = "mqtt/review_regressions/mod.rs"]
mod review_regressions;

#[path = "mqtt/exchange_forwarding.rs"]
mod exchange_forwarding;

#[path = "mqtt/security_and_audit.rs"]
mod security_and_audit;

#[path = "mqtt/spec_conformance.rs"]
mod spec_conformance;

#[path = "mqtt/will_semantics.rs"]
mod will_semantics;

#[path = "mqtt/retained_kv.rs"]
mod retained_kv;

#[path = "mqtt/session_kv.rs"]
mod session_kv;

#[path = "mqtt/partition_qualification.rs"]
mod partition_qualification;

#[path = "mqtt/partition_journal_recovery.rs"]
mod partition_journal_recovery;

#[path = "mqtt/partition_auto_failover.rs"]
mod partition_auto_failover;

#[path = "mqtt/route_offload.rs"]
mod route_offload;
