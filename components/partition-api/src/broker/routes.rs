//! MQTT incarnation-scoped subscription route checkpoint DTOs for PM broker metadata.

use serde::{Deserialize, Serialize};

use super::BrokerCursor;

/// Absolute presence update for one ordinary MQTT topic filter.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct OrdinaryRouteChange {
    pub filter: String,
    pub present: bool,
}

/// Absolute member-count update for one `$share/{share_group}/{filter}` entry (`0` deletes).
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct SharedRouteChange {
    pub share_group: String,
    pub filter: String,
    pub local_members: u32,
}

/// Result of `ApplyRouteDelta`.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct ApplyRouteDeltaResult {
    pub route_version: u64,
}

/// One persisted `$share` subscription weight.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct SharedRouteEntry {
    pub share_group: String,
    pub filter: String,
    pub local_members: u32,
}

/// One consistent page of ordinary and shared routes for a peer incarnation.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct ReadRoutesPage {
    pub route_version: u64,
    pub ordinary: Vec<String>,
    pub shared: Vec<SharedRouteEntry>,
    pub next: Option<BrokerCursor>,
}

/// Result of one bounded `DropRoutes` cleanup page for a confirmed-dead peer.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct DropRoutesResult {
    pub deleted: u32,
    pub done: bool,
    pub next: Option<BrokerCursor>,
}
