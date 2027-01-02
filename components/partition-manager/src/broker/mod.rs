//! PM broker metadata domain model, Raft entry/outcome envelopes, clock guard, and executors.

pub mod keys;
pub mod mysql;
pub mod rocks;

use std::sync::Mutex;
use std::time::{Instant, SystemTime, UNIX_EPOCH};

use partition_api::broker::{
    BrokerError, BrokerMutateRequest, BrokerPolicy, BrokerReply, BrokerResult,
    DEFAULT_BROKER_REQUEST_TTL_MS, DeathReason, INITIAL_PRODUCER_ID_SEED, RouteCleanupState,
    StagingKind,
};
use partition_api::control::{Command, Outcome};
use serde::{Deserialize, Serialize};
use uuid::Uuid;

/// Unified PM Raft log entry separating placement transitions from broker metadata transitions.
#[derive(Clone, Debug, Serialize, Deserialize)]
#[allow(clippy::large_enum_variant)]
pub enum PmEntry {
    Placement(Command),
    Broker(BrokerRaftCommand),
}

impl std::fmt::Display for PmEntry {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Placement(cmd) => write!(f, "Placement({})", cmd.request),
            Self::Broker(BrokerRaftCommand::InitPolicy { cluster, .. }) => {
                write!(f, "Broker::InitPolicy({cluster})")
            }
            Self::Broker(BrokerRaftCommand::Mutate { req, .. }) => {
                write!(f, "Broker::Mutate({})", req.request_id)
            }
            Self::Broker(BrokerRaftCommand::SettleExpiries { cluster, .. }) => {
                write!(f, "Broker::SettleExpiries({cluster})")
            }
            Self::Broker(BrokerRaftCommand::GcExpired { cluster, .. }) => {
                write!(f, "Broker::GcExpired({cluster})")
            }
        }
    }
}

/// Unified PM Raft apply outcome matching [`PmEntry`].
#[derive(Clone, Debug, Serialize, Deserialize)]
#[allow(clippy::large_enum_variant)]
pub enum PmOutcome {
    Placement(Outcome),
    Broker(BrokerReply),
}

/// Replicated broker metadata commands (including private leader-internal maintenance entries).
#[derive(Clone, Debug, Serialize, Deserialize)]
#[allow(clippy::large_enum_variant)]
pub enum BrokerRaftCommand {
    /// Private one-time cluster initialization entry committing `BrokerPolicy`, `namespace_id`,
    /// counters, and ATG root nodes.
    InitPolicy {
        cluster: String,
        policy: BrokerPolicy,
        namespace_id: Uuid,
        stamp_ms: u64,
    },
    /// Leader-stamped public broker mutation.
    Mutate {
        cluster: String,
        term: u64,
        stamp_ms: u64,
        req: BrokerMutateRequest,
    },
    /// Private bounded expiry settlement command triggered before `ListLive` / group authority.
    SettleExpiries {
        cluster: String,
        stamp_ms: u64,
        max_count: u32,
    },
    /// Private bounded GC of expired receipts and uncommitted staged versions.
    GcExpired {
        cluster: String,
        stamp_ms: u64,
        max_batch: u32,
    },
}

/// Durable cluster-wide broker policy record persisted once at initialization.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct BrokerPolicyRecord {
    pub policy: BrokerPolicy,
    pub namespace_id: Uuid,
    pub ever_served_mqtt: bool,
}

/// Durable independent monotonic counters for broker metadata (never touches `PartitionMap.revision`).
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct BrokerCounters {
    pub time_floor_ms: u64,
    pub replay_floor_ms: u64,
    pub membership_epoch: u64,
    pub kafka_epoch: u64,
    pub next_broker_id: i32,
    pub topic_visibility_revision: u64,
    pub bindings_revision: u64,
    pub groups_revision: u64,
    pub atg_head: u64,
    pub next_provision_seq: u64,
    pub next_producer_id: i64,
    pub next_staged_version: u64,
    pub next_binding_id: u64,
}

impl Default for BrokerCounters {
    fn default() -> Self {
        Self {
            time_floor_ms: 0,
            replay_floor_ms: 0,
            membership_epoch: 0,
            kafka_epoch: 0,
            next_broker_id: 1,
            topic_visibility_revision: 0,
            bindings_revision: 0,
            groups_revision: 0,
            atg_head: 0,
            next_provision_seq: 1,
            next_producer_id: INITIAL_PRODUCER_ID_SEED,
            next_staged_version: 2,
            next_binding_id: 1,
        }
    }
}

/// Durable idempotency receipt for a committed mutation.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct ReceiptRecord {
    pub fingerprint: [u8; 32],
    pub valid_until_ms: u64,
    pub result: BrokerResult,
}

/// Durable immutable first-death decision for a `(broker_id, incarnation_id)`.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct DeathRecord {
    pub died_at_ms: u64,
    pub reason: DeathReason,
    #[serde(default)]
    pub route_cleanup_state: RouteCleanupState,
}

/// Durable boot-ID lookup pointing to the registered `(broker_id, incarnation_id)`.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct BootLookupRecord {
    pub broker_id: i32,
    pub incarnation_id: u64,
}

/// Metadata for a staged multi-part version upload (group snapshot or typed topic bindings).
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct StagedVersionMeta {
    pub owner_key: Vec<u8>,
    pub kind: StagingKind,
    pub staged_version: u64,
    pub base_version: u64,
    pub expected_records: u32,
    pub expected_bytes: u64,
    pub uploaded_records: u32,
    pub uploaded_bytes: u64,
    pub next_ordinal: u32,
    pub created_at_ms: u64,
    pub expires_at_ms: u64,
    pub committed: bool,
    #[serde(default)]
    pub caller_broker_id: i32,
    #[serde(default)]
    pub caller_incarnation_id: u64,
    #[serde(default)]
    pub operation_id: Option<Uuid>,
    #[serde(default)]
    pub is_create: bool,
    #[serde(default)]
    pub default_filter: Option<String>,
    #[serde(default)]
    pub claimed: bool,
}

/// Maximum staged bytes per individual upload (64 MiB), per owner (128 MiB), cluster (512 MiB).
pub const MAX_STAGED_BYTES_PER_UPLOAD: u64 = 64 * 1024 * 1024;
pub const MAX_STAGED_BYTES_PER_OWNER: u64 = 128 * 1024 * 1024;
pub const MAX_STAGED_BYTES_CLUSTER: u64 = 512 * 1024 * 1024;
/// Default uncommitted staged upload TTL (5 minutes).
pub const STAGED_UPLOAD_TTL_MS: u64 = 5 * 60 * 1_000;

/// Conservative automatic expiry predicate: `now > last_renewal + TTL + 2 * max_clock_error`.
#[inline]
pub fn is_peer_expired(last_renewal_ms: u64, now_ms: u64, policy: &BrokerPolicy) -> bool {
    let deadline = last_renewal_ms
        .saturating_add(policy.broker_ttl_ms)
        .saturating_add(policy.max_clock_error_ms.saturating_mul(2));
    now_ms > deadline
}

/// Validate a mutation's finite `valid_until_ms` window against authoritative `stamp_ms`,
/// `replay_floor_ms`, and `policy.max_clock_error_ms`.
pub fn validate_request_window(
    valid_until_ms: u64,
    stamp_ms: u64,
    replay_floor_ms: u64,
    policy: &BrokerPolicy,
) -> Result<(), BrokerError> {
    if valid_until_ms <= replay_floor_ms || valid_until_ms < stamp_ms {
        return Err(BrokerError::Expired);
    }
    let max_allowed = stamp_ms
        .saturating_add(DEFAULT_BROKER_REQUEST_TTL_MS)
        .saturating_add(policy.max_clock_error_ms.saturating_mul(2));
    if valid_until_ms > max_allowed {
        return Err(BrokerError::Invalid {
            message: "valid_until_ms exceeds allowed request validity window".into(),
        });
    }
    Ok(())
}

/// Convert `common::config::BrokerMetadataConfig` into `partition_api::broker::BrokerPolicy`.
pub fn policy_from_config(cfg: &common::config::BrokerMetadataConfig) -> BrokerPolicy {
    BrokerPolicy {
        broker_ttl_ms: cfg.broker_ttl_ms,
        atg_generalize_thresholds: cfg.atg_generalize_thresholds.clone(),
        max_clock_error_ms: cfg.max_clock_error_ms,
        mqtt_routes_table_id: cfg.mqtt_routes_table_id,
        mqtt_routes_buckets: cfg.mqtt_routes_buckets,
        kafka_group_payloads_table_id: cfg.kafka_group_payloads_table_id,
        kafka_group_payloads_buckets: cfg.kafka_group_payloads_buckets,
        offload_dev_rf: cfg.offload_dev_rf,
    }
}

/// Local monotonic-vs-wall-clock sanity checker detecting backwards or excessive wall-clock jumps.
pub struct ClockGuard {
    max_error_ms: u64,
    anchor: Mutex<(Instant, u64)>,
}

impl ClockGuard {
    pub fn new(max_error_ms: u64) -> Self {
        let wall = current_unix_ms();
        Self {
            max_error_ms,
            anchor: Mutex::new((Instant::now(), wall)),
        }
    }

    /// Sample UTC Unix milliseconds and verify the wall clock has not jumped backwards
    /// or forward beyond `2 * max_error_ms` relative to the monotonic clock.
    pub fn sample_checked(&self, persisted_floor_ms: u64) -> Result<u64, &'static str> {
        let now_mono = Instant::now();
        let now_wall = current_unix_ms();
        let bound = self.max_error_ms.saturating_mul(2);
        if persisted_floor_ms > now_wall.saturating_add(bound) {
            return Err("wall clock jumped backwards beyond 2 * max_clock_error_ms vs floor");
        }
        let mut guard = self.anchor.lock().unwrap();
        let (prev_mono, prev_wall) = *guard;
        let expected_wall = prev_wall.saturating_add(
            now_mono
                .saturating_duration_since(prev_mono)
                .as_millis()
                .min(u64::MAX as u128) as u64,
        );
        if expected_wall > now_wall.saturating_add(bound) {
            return Err("wall clock jumped backwards beyond 2 * max_clock_error_ms");
        }
        if now_wall > expected_wall.saturating_add(bound.saturating_mul(4).max(5_000)) {
            return Err("wall clock jumped forwards excessively");
        }
        *guard = (now_mono, now_wall);
        Ok(now_wall.max(persisted_floor_ms))
    }
}

pub fn current_unix_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis() as u64
}
