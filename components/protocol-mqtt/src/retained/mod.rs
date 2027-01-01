//! MQTT retained message store backed by the broker partition KV layer (`partition-client`).
//!
//! ## Key & Namespace Layout
//!
//! All retained records live in a single Object Table (`RetainedConfig::table_id`, default `1`):
//! - Namespace `NS_NORMAL = 1`: non-`$` topics (`!topic.starts_with('$')`)
//! - Namespace `NS_SYSTEM = 2`: `$`-prefixed topics (`topic.starts_with('$')`, e.g. `$SYS/...`)
//! - `PartitionKey`: exact UTF-8 topic bytes (case-sensitive, empty levels preserved verbatim)
//! - `RowKey`: `b"r"` (current value), `b"v"` (permanent mutation generation)
//!
//! Every put, deletion and conditional expiry cleanup advances the generation in the same
//! batch. It must outlive even absent values: a delayed intent can survive indefinitely.
//! Only the value row is delivered or counted; it sorts before its guard, so a stale cursor
//! can still restart after the last examined topic even if a page ended between the rows.
//!
//! Separating `$` topics into `NS_SYSTEM` enforces `[MQTT-4.7.2-1]` structurally at the
//! partition-key level: root `#` and leading `+` filters scan `NS_NORMAL` and never touch `$`
//! ranges, while `$SYS/#` and `$SYS/+/...` scan `NS_SYSTEM`.
//!
//! ## Scan Consistency & Restart Contract
//!
//! Wildcard queries pick one logical `read_time` for expiry filtering and stream pages in
//! lexicographic key order from intersecting ranges only. If a range mutates, reopens, or moves
//! mid-scan and invalidates the server cursor (`Error::StaleCursor`), the stream restarts from
//! `[last_seen_topic, 0x00]..upper_bound` via `Scan::Range` with a bounded retry budget. Already
//! examined keys are never re-delivered (no duplicates) and every successful page advances
//! monotonically (no starvation). Storage or retry exhaustion errors propagate explicitly rather
//! than returning silent partial results.

use std::time::{SystemTime, UNIX_EPOCH};

use broker_core::config::BrokerConfig;
use broker_core::record_batch::MqttRecordMetadata;
use bytes::Bytes;
use partition_client::{Key, PageLimit, TableId};
use uuid::Uuid;

mod codec;
mod scan;
mod store;
#[cfg(test)]
mod tests;

pub use codec::{estimate_retained_put_wal_bytes, estimate_single_put_wal_bytes};
pub use scan::RetainedScanStream;
pub use store::RetainedStore;

/// Namespace for regular (non-`$`) MQTT topics.
pub const NS_NORMAL: u16 = 1;
/// Namespace for `$`-prefixed MQTT topics (`$SYS/...`, enforcing `[MQTT-4.7.2-1]`).
pub const NS_SYSTEM: u16 = 2;
/// Row key storing the current retained record under `(table_id, namespace, topic)`.
pub const ROW_CURRENT: &[u8] = b"r";

/// Maximum encoded SlateDB WAL frame size (1 MiB, matching `slatedb_wal::MAX_FRAME_BYTES`).
pub const MAX_WAL_FRAME_BYTES: usize = 1024 * 1024;

const MAX_STALE_CURSOR_CONSECUTIVE_RETRIES: usize = 8;
const MAX_STALE_CURSOR_TOTAL_RESTARTS: usize = 64;
const MAX_SCAN_PAGE_ITEMS: usize = 1024;
const MAX_SCAN_PAGE_BYTES: usize = 4 * 1024 * 1024;

/// Configuration for [`RetainedStore`].
#[derive(Debug, Clone, Copy)]
pub struct RetainedConfig {
    pub table_id: TableId,
    pub scan_page_items: usize,
    pub scan_page_bytes: usize,
}

impl Default for RetainedConfig {
    fn default() -> Self {
        Self {
            table_id: TableId(1),
            scan_page_items: 64,
            scan_page_bytes: 1024 * 1024,
        }
    }
}

impl RetainedConfig {
    pub fn from_broker_config(cfg: &BrokerConfig) -> Self {
        Self {
            table_id: TableId(cfg.mqtt_retained_table_id),
            scan_page_items: cfg
                .mqtt_retained_scan_page_items
                .clamp(1, MAX_SCAN_PAGE_ITEMS),
            scan_page_bytes: cfg
                .mqtt_retained_scan_page_bytes
                .clamp(1024, MAX_SCAN_PAGE_BYTES),
        }
    }

    pub fn page_limit(&self) -> PageLimit {
        PageLimit {
            items: self.scan_page_items.clamp(1, MAX_SCAN_PAGE_ITEMS),
            bytes: self.scan_page_bytes.clamp(1024, MAX_SCAN_PAGE_BYTES),
        }
    }
}

/// One resolved retained message ready for delivery to a subscribing MQTT client.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ResolvedRetained {
    pub topic: String,
    pub timestamp_ms: u64,
    pub revision: u64,
    pub payload: Bytes,
    pub meta: MqttRecordMetadata,
}

/// Durable retained-mutation intent shared by QoS 2 and retained-Will recovery paths.
///
/// Persisted in SQL (QoS 2) or Will KV progress BEFORE calling the partition
/// layer so that retries after lost responses or broker crashes reuse the exact same `op_id`,
/// `timestamp_ms`, and conditional `observed_rev` guard.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct RetainedIntent {
    /// Stable operation UUID submitted as the partition-layer idempotency receipt key.
    pub op_id: Uuid,
    /// Fixed publish timestamp (ms) so re-encoded values and expiry are byte-identical on retry.
    pub timestamp_ms: u64,
    /// Revision of the permanent generation row (`0` => `Condition::Absent`;
    /// `> 0` => `Condition::Revision(observed_rev)`).
    pub observed_rev: u64,
}

/// Outcome of applying a durable [`RetainedIntent`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ApplyIntentOutcome {
    /// Durably committed (or replayed via matching partition receipt) at the returned revision.
    Applied(u64),
    /// A newer mutation already changed this topic before this intent reached KV;
    /// the newer value or deletion was preserved untouched.
    Superseded,
}

/// Map a concrete MQTT topic name to its partition namespace (`NS_NORMAL` vs `NS_SYSTEM`).
#[inline]
pub fn topic_namespace(topic: &str) -> u16 {
    if topic.starts_with('$') {
        NS_SYSTEM
    } else {
        NS_NORMAL
    }
}

/// Build the ordered partition KV [`Key`] for the current retained record of `topic`.
pub fn topic_key(table_id: TableId, topic: &str) -> Key {
    Key::new(
        table_id,
        topic_namespace(topic),
        Bytes::copy_from_slice(topic.as_bytes()),
        Bytes::from_static(ROW_CURRENT),
    )
}

fn unix_now_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis() as u64
}
