//! PM route-cleanup tracking DTOs for confirmed-dead MQTT broker incarnations.
//!
//! Actual MQTT route checkpoints live in routed PS-KV (`mqtt_routes`). PM tracks only
//! whether a confirmed-dead incarnation requires PS-KV route cleanup before death-record GC.

use serde::{Deserialize, Serialize};

use super::{BrokerCursor, Peer};

/// Durable route cleanup status attached to each `broker_incarnation_death` record.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[repr(u8)]
pub enum RouteCleanupState {
    /// Incarnation never served MQTT (`mqtt_port == 0`) and could not open routes.
    #[default]
    NotApplicable = 0,
    /// Incarnation was MQTT-capable (`mqtt_port != 0`); PS-KV guard closure & purge pending.
    Pending = 1,
    /// PS-KV guard closed, route rows exhausted, and `RecordRoutesCleared` committed in PM.
    Done = 2,
}

impl RouteCleanupState {
    pub fn from_u8(v: u8) -> Option<Self> {
        match v {
            0 => Some(Self::NotApplicable),
            1 => Some(Self::Pending),
            2 => Some(Self::Done),
            _ => None,
        }
    }
}

/// One confirmed-dead MQTT incarnation awaiting PS-KV route guard closure and purge.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct PendingRouteCleanup {
    pub peer: Peer,
    pub died_at_ms: u64,
}

/// One bounded page of pending route cleanups returned by `ListPendingRouteCleanups`.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct PendingRouteCleanupsPage {
    pub entries: Vec<PendingRouteCleanup>,
    pub next: Option<BrokerCursor>,
}
