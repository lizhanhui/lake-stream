//! Adaptive Trie Generalization (ATG) DTOs for PM broker metadata.

use serde::{Deserialize, Serialize};

use super::BrokerCursor;
use super::topics::TopicExtentPolicy;

/// Domain-separated root ID for standard (non-`$`) MQTT topics (`"LSATG_ST"`).
pub const ROOT_STANDARD: u64 = 0x4C53_4154_475F_5354;
/// Domain-separated root ID for `$`-prefixed MQTT topics (`"LSATG_SY"`).
pub const ROOT_DOLLAR: u64 = 0x4C53_4154_475F_5359;

/// Disjoint prefix-trie root namespaces (`[MQTT-4.7.2-1]`).
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[repr(u8)]
pub enum AtgNamespaceRoot {
    Standard = 0,
    SystemDollar = 1,
}

impl AtgNamespaceRoot {
    pub fn from_u8(v: u8) -> Option<Self> {
        match v {
            0 => Some(Self::Standard),
            1 => Some(Self::SystemDollar),
            _ => None,
        }
    }

    #[inline]
    pub fn for_first_segment(first: &str) -> Self {
        if first.starts_with('$') {
            Self::SystemDollar
        } else {
            Self::Standard
        }
    }

    #[inline]
    pub const fn root_node_id(self) -> u64 {
        match self {
            Self::Standard => ROOT_STANDARD,
            Self::SystemDollar => ROOT_DOLLAR,
        }
    }
}

/// Outgoing branch kind stored in `broker_atg_branch`.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[repr(u8)]
pub enum AtgBranchKind {
    ExactSegment = 1,
    GeneralizedWildcard = 2,
    TerminalStream = 3,
}

impl AtgBranchKind {
    pub fn from_u8(v: u8) -> Option<Self> {
        match v {
            1 => Some(Self::ExactSegment),
            2 => Some(Self::GeneralizedWildcard),
            3 => Some(Self::TerminalStream),
            _ => None,
        }
    }
}

/// Provisioning state for an ATG terminal stream intent.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[repr(u8)]
pub enum AtgStreamState {
    Provisioning = 0,
    Ready = 1,
}

impl AtgStreamState {
    pub fn from_u8(v: u8) -> Option<Self> {
        match v {
            0 => Some(Self::Provisioning),
            1 => Some(Self::Ready),
            _ => None,
        }
    }
}

/// Immutable LakeStream stream parameters persisted for an ATG terminal route.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub struct AtgStreamSpec {
    pub replication_factor: u8,
    pub storage_class: u8,
    pub timestamp_type: u8,
    pub extent_policy: TopicExtentPolicy,
}

/// Result of `StepAtg`.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct StepAtgResult {
    pub child_node_id: u64,
    pub used_wildcard: bool,
    pub atg_epoch: u64,
}

/// Result of `BeginAtgStream`.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct BeginAtgStreamResult {
    pub state: AtgStreamState,
    pub stream_id: Option<u32>,
    pub spec: AtgStreamSpec,
}

/// Result of `PublishAtgStream`.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct PublishAtgStreamResult {
    pub stream_id: u32,
    pub won_race: bool,
    pub atg_epoch: u64,
}

/// One append-only ATG branch entry returned in ascending `atg_epoch` order.
///
/// For `AtgBranchKind::TerminalStream`, `terminal_stream_id` carries the immutable
/// stream ID joined from `broker_atg_stream(route_hash)` at `atg_epoch <= read_epoch`.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct AtgBranchEntry {
    pub atg_epoch: u64,
    pub parent_node_id: u64,
    pub branch_kind: AtgBranchKind,
    pub segment: String,
    pub child_node_id: u64,
    pub terminal_stream_id: Option<u32>,
}

/// One consistent page of ATG branches at pinned `read_epoch`.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct AtgPage {
    pub read_epoch: u64,
    pub entries: Vec<AtgBranchEntry>,
    pub next: Option<BrokerCursor>,
}

/// One pending ATG stream intent returned for controller recovery.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct PendingAtgStreamRecord {
    pub route_hash: u64,
    pub parent_node_id: u64,
    pub route_pattern: String,
    pub spec: AtgStreamSpec,
}
