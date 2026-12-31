//! Durable Will lifecycle and at-least-once dispatch for MQTT v3.1.1 / v5.0.
//!
//! Once a Will is detached as Ready, only its immutable Will ID and KV progress matter;
//! the session may already be gone or belong to a new owner. Routing is at least once:
//! losing a reply or checkpoint after a successful append can duplicate delivery. After
//! the Routed checkpoint, retries only reconcile retained state and cleanup.

mod background;
mod coordinator;
#[cfg(any(test, feature = "fault-injection"))]
mod faults;
mod record;
mod store;
mod work;

use std::sync::Arc;

use broker_core::BrokerContext;

use crate::retained::RetainedStore;
use crate::store::MqttStateStore;

pub use record::{WillBody, WillClaim, WillPair, WillProgress, WillStep};
#[cfg(test)]
pub(crate) use store::covers_mqtt_objects;
pub use store::{NS_WILL, WillStore, parse_row_key};
pub(crate) use store::{is_redirect_only, verify_mqtt_table_coverage};
pub(crate) use work::{ABORTED_TOMBSTONE_GRACE_MS, STAGING_TIMEOUT_MS};
pub use work::{PurgeWork, WillWork, WillWorkPage, WorkState};

/// Coordinates Will dispatch and owns the background recovery state.
pub struct WillCoordinator {
    ctx: Arc<BrokerContext>,
    store: MqttStateStore,
    retained: Arc<RetainedStore>,
    wills: Arc<WillStore>,
    background: background::Background,
    #[cfg(any(test, feature = "fault-injection"))]
    faults: faults::Interruptions,
}

impl WillCoordinator {
    pub fn new(
        ctx: Arc<BrokerContext>,
        store: MqttStateStore,
        retained: Arc<RetainedStore>,
        wills: Arc<WillStore>,
    ) -> Arc<Self> {
        Arc::new(Self {
            ctx,
            store,
            retained,
            wills,
            background: background::Background::default(),
            #[cfg(any(test, feature = "fault-injection"))]
            faults: faults::Interruptions::default(),
        })
    }
}
