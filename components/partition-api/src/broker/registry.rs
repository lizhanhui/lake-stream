//! Registry, liveness, clock, and incarnation-death DTOs for PM broker metadata.

use serde::{Deserialize, Serialize};
use uuid::Uuid;

use super::{BrokerCursor, Peer};

/// Lifecycle state of a registered broker node.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[repr(u8)]
pub enum BrokerNodeState {
    Alive = 1,
    Dead = 2,
}

impl BrokerNodeState {
    pub fn from_u8(v: u8) -> Option<Self> {
        match v {
            1 => Some(Self::Alive),
            2 => Some(Self::Dead),
            _ => None,
        }
    }
}

/// Reason a broker incarnation transitioned to confirmed death.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[repr(u8)]
pub enum DeathReason {
    Stopped = 1,
    Expired = 2,
    Replaced = 3,
}

impl DeathReason {
    pub fn from_u8(v: u8) -> Option<Self> {
        match v {
            1 => Some(Self::Stopped),
            2 => Some(Self::Expired),
            3 => Some(Self::Replaced),
            _ => None,
        }
    }
}

/// Listener endpoints and capabilities advertised by one broker process.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct BrokerAdvertisement {
    pub host: String,
    pub kafka_port: u16,
    pub mqtt_port: u16,
    pub mesh_port: u16,
    pub ps_endpoint: String,
    pub sqs_enabled: bool,
    pub rack: String,
}

/// Durable broker node descriptor returned by PM registry reads.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct BrokerNodeRecord {
    pub peer: Peer,
    pub boot_id: Uuid,
    pub advertisement: BrokerAdvertisement,
    pub state: BrokerNodeState,
    pub last_renewal_ms: u64,
    pub renewal_seq: u64,
    pub last_kafka_join_epoch: u64,
}

/// Outcome of `LookupBoot(boot_id)`.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum BootStatus {
    /// Boot UUID has no committed registration record.
    Absent,
    /// Boot UUID is the currently active registration for this broker ID.
    Active(BrokerNodeRecord),
    /// Boot UUID succeeded earlier but was later stopped, expired, or replaced.
    Replaced {
        peer: Peer,
        current_incarnation_id: u64,
    },
}

/// Exact registration status returned by `CheckRegistration(peer)`.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum RegistrationStatus {
    Live {
        last_renewal_ms: u64,
        membership_epoch: u64,
        kafka_epoch: u64,
    },
    Dead {
        died_at_ms: u64,
    },
    Replaced {
        current_incarnation_id: u64,
        died_at_ms: Option<u64>,
    },
    Absent,
}

/// Result of `Register`.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct RegisterOutcome {
    pub peer: Peer,
    pub membership_epoch: u64,
    pub kafka_epoch: u64,
    pub broker_ttl_ms: u64,
    pub committed_at_ms: u64,
}

/// Result of `Renew`.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct RenewOutcome {
    pub renewal_seq: u64,
    pub committed_at_ms: u64,
    pub membership_epoch: u64,
    pub kafka_epoch: u64,
}

/// One page of live broker peers sorted by ascending `broker_id`.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct LivePeersPage {
    pub membership_epoch: u64,
    pub kafka_epoch: u64,
    pub eval_time_ms: u64,
    pub ever_served_mqtt: bool,
    pub peers: Vec<BrokerNodeRecord>,
    pub next: Option<BrokerCursor>,
}

/// Authoritative PM time sample paired with optional first confirmed death time.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct DeathAndNowResult {
    pub died_at_ms: Option<u64>,
    pub now_ms: u64,
}

/// One confirmed death candidate eligible for conditional GC.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
pub struct DeathCandidate {
    pub broker_id: i32,
    pub incarnation_id: u64,
    pub died_at_ms: u64,
}

/// One page of confirmed deaths older than the 24-hour retention threshold.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct DeathCandidatesPage {
    pub now_ms: u64,
    pub candidates: Vec<DeathCandidate>,
    pub next: Option<BrokerCursor>,
}

/// Result of conditional death-record garbage collection.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct CollectDeathsResult {
    pub deleted: u32,
}
