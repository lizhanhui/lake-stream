//! MQTT retained message store backed by the broker partition KV layer (`broker-kv`).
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

use std::sync::Arc;
use std::sync::atomic::Ordering;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use broker_core::BrokerContext;
use broker_core::config::BrokerConfig;
use broker_core::errors::{BrokerError, InternalSnafu, InvalidConfigSnafu, MessageTooLargeSnafu};
use broker_core::metrics::BrokerMetrics;
use broker_core::record_batch::MqttRecordMetadata;
use broker_core::routing::TopicFilter;
use broker_kv::{
    Condition, Cursor, Error as KvError, Key, Mutation, PageLimit, PartitionClient, Query, Record,
    Scan, TableId, UnavailableSnafu,
};
use bytes::{Buf, BufMut, Bytes, BytesMut};
use log::debug;
use uuid::Uuid;

/// Namespace for regular (non-`$`) MQTT topics.
pub const NS_NORMAL: u16 = 1;
/// Namespace for `$`-prefixed MQTT topics (`$SYS/...`, enforcing `[MQTT-4.7.2-1]`).
pub const NS_SYSTEM: u16 = 2;
/// Row key storing the current retained record under `(table_id, namespace, topic)`.
pub const ROW_CURRENT: &[u8] = b"r";
const ROW_GENERATION: &[u8] = b"v";
const GENERATION_V1: &[u8] = &[1];

/// Version tag for [`RetainedRecordValue`] (kept separate from `partition_api::ordered::VERSION`).
const VALUE_CODEC_VERSION: u8 = 1;

/// Maximum encoded SlateDB WAL frame size (1 MiB, matching `slatedb_wal::MAX_FRAME_BYTES`).
pub const MAX_WAL_FRAME_BYTES: usize = 1024 * 1024;

// Exact WAL batch framing overhead constants mirroring `components/partition-server/src/codec.rs`.
const WAL_FRAME_HEADER: usize = 52;
const WAL_ROW_OVERHEAD: usize = 26;
const WAL_VALUE_HEADER: usize = 17;
const WAL_REVISION_KEY_LEN: usize = 2;
const WAL_REVISION_VAL_LEN: usize = 8;
const WAL_RECEIPT_VAL_LEN: usize = 48;
const WAL_KEY_FIXED_PREFIX: usize = 8; // version (1) + tag (1) + table (4) + ns (2)
const WAL_KEY_GROUP_TERM: usize = 2; // 0x00 0x00
const WAL_RECEIPT_ID_LEN: usize = 16;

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

fn generation_key(key: &Key) -> Key {
    Key {
        row: Bytes::from_static(ROW_GENERATION),
        ..key.clone()
    }
}

fn guarded_batch(current: Mutation, condition: Condition) -> [Mutation; 2] {
    let guard = Mutation::put(
        generation_key(&current.key),
        Bytes::from_static(GENERATION_V1),
    )
    .when(condition);
    [current, guard]
}

/// Versioned retained record value stored under `ROW_CURRENT`.
#[derive(Debug, Clone, PartialEq, Eq)]
struct RetainedRecordValue {
    timestamp_ms: u64,
    metadata: MqttRecordMetadata,
    payload: Bytes,
}

impl RetainedRecordValue {
    fn encode(&self) -> Bytes {
        let metadata_bytes = self.metadata.encode();
        let cap = 1 + 8 + 4 + metadata_bytes.len() + 4 + self.payload.len();
        let mut buf = BytesMut::with_capacity(cap);
        buf.put_u8(VALUE_CODEC_VERSION);
        buf.put_u64(self.timestamp_ms);
        buf.put_u32(metadata_bytes.len() as u32);
        buf.extend_from_slice(&metadata_bytes);
        buf.put_u32(self.payload.len() as u32);
        buf.extend_from_slice(&self.payload);
        buf.freeze()
    }

    fn decode(mut src: Bytes) -> Result<Self, BrokerError> {
        let corrupt = |msg: &str| {
            InternalSnafu {
                message: format!("corrupt retained KV value: {msg}"),
            }
            .build()
        };
        if src.len() < 1 + 8 + 4 + 4 {
            return Err(corrupt("truncated header"));
        }
        let version = src.get_u8();
        if version != VALUE_CODEC_VERSION {
            return Err(corrupt(&format!("unsupported codec version {version}")));
        }
        let timestamp_ms = src.get_u64();
        let metadata_len = src.get_u32() as usize;
        if src.len() < metadata_len + 4 {
            return Err(corrupt("truncated metadata"));
        }
        let raw_metadata = src.split_to(metadata_len);
        let metadata = MqttRecordMetadata::decode(&raw_metadata)
            .ok_or_else(|| corrupt("invalid MqttRecordMeta"))?;
        let payload_len = src.get_u32() as usize;
        if src.len() != payload_len {
            return Err(corrupt("payload length mismatch"));
        }
        Ok(Self {
            timestamp_ms,
            metadata,
            payload: src,
        })
    }
}

fn encoded_group_len(key: &Key) -> usize {
    let escaped_pk_len: usize = key
        .partition
        .key
        .iter()
        .map(|&b| if b == 0 { 2 } else { 1 })
        .sum();
    WAL_KEY_FIXED_PREFIX + escaped_pk_len + WAL_KEY_GROUP_TERM
}

/// Exact WAL frame size for one put, including the revision, receipt and value header.
pub fn estimate_single_put_wal_bytes(key: &Key, encoded_value_len: usize) -> usize {
    let group_len = encoded_group_len(key);
    let encoded_key_len = group_len + key.row.len();
    let receipt_key_len = group_len + WAL_RECEIPT_ID_LEN;

    WAL_FRAME_HEADER
        .saturating_add(WAL_ROW_OVERHEAD * 2)
        .saturating_add(WAL_REVISION_KEY_LEN + WAL_REVISION_VAL_LEN)
        .saturating_add(receipt_key_len + WAL_RECEIPT_VAL_LEN)
        .saturating_add(WAL_ROW_OVERHEAD + encoded_key_len)
        .saturating_add(WAL_VALUE_HEADER)
        .saturating_add(encoded_value_len)
}

/// Exact two-row retained put budget, including the non-expiring generation row.
pub fn estimate_retained_put_wal_bytes(key: &Key, encoded_value_len: usize) -> usize {
    estimate_single_put_wal_bytes(key, encoded_value_len)
        .saturating_add(WAL_ROW_OVERHEAD + encoded_group_len(key) + ROW_GENERATION.len())
        .saturating_add(WAL_VALUE_HEADER + GENERATION_V1.len())
}

/// MQTT retained message store backed exclusively by the partition KV layer (`PartitionClient`).
pub struct RetainedStore {
    kv: Option<PartitionClient>,
    config: RetainedConfig,
    metrics: Option<Arc<BrokerMetrics>>,
}

impl RetainedStore {
    /// Construct a [`RetainedStore`] directly over an active [`PartitionClient`].
    pub fn new(kv: PartitionClient, config: RetainedConfig) -> Arc<Self> {
        Arc::new(Self {
            kv: Some(kv),
            config,
            metrics: None,
        })
    }

    /// Construct a [`RetainedStore`] from [`BrokerContext`].
    ///
    /// Fails fast with [`BrokerError::InvalidConfig`] when `mqtt_retain_available` is enabled on a
    /// serving broker without a configured partition client (`[partition]` or `[local_kv]`).
    pub fn from_context(ctx: &BrokerContext) -> Result<Arc<Self>, BrokerError> {
        if ctx.config.mqtt_retain_available
            && ctx.config.mqtt_server_reference.is_none()
            && ctx.kv.is_none()
        {
            return InvalidConfigSnafu {
                message: "mqtt_retain_available=true requires BrokerContext::kv ([partition] or [local_kv])",
            }
            .fail();
        }
        Ok(Arc::new(Self {
            kv: ctx.kv.clone(),
            config: RetainedConfig::from_broker_config(&ctx.config),
            metrics: Some(ctx.metrics.clone()),
        }))
    }

    pub fn config(&self) -> RetainedConfig {
        self.config
    }

    fn require_kv(&self) -> Result<&PartitionClient, BrokerError> {
        self.kv
            .as_ref()
            .ok_or_else(|| BrokerError::from(UnavailableSnafu.build()))
    }

    /// Point-read a single retained message for `topic` at the current wall time.
    pub async fn get(&self, topic: &str) -> Result<Option<ResolvedRetained>, BrokerError> {
        self.get_at(topic, unix_now_ms()).await
    }

    /// Point-read a single retained message for `topic` using a caller-chosen logical `read_time_ms`.
    pub async fn get_at(
        &self,
        topic: &str,
        read_time_ms: u64,
    ) -> Result<Option<ResolvedRetained>, BrokerError> {
        let started = Instant::now();
        let kv = self.require_kv()?;
        let key = topic_key(self.config.table_id, topic);
        let res = match kv.get(&key).await {
            Ok(Some(rec)) => self.decode_live_record(topic, rec, read_time_ms).await,
            Ok(None) => Ok(None),
            Err(e) => Err(e.into()),
        };
        if let Some(ref m) = self.metrics {
            m.mqtt_retained_gets_total.fetch_add(1, Ordering::Relaxed);
            m.record_mqtt_retained_latency(2, started.elapsed());
            if res.is_err() {
                m.mqtt_retained_errors_total.fetch_add(1, Ordering::Relaxed);
            }
        }
        res
    }

    /// Conditionally delete an expired retained record ONLY if the topic is still at
    /// `observed_revision`. Never clobbers a newer publish or concurrent update.
    ///
    /// Returns `Ok(true)` if the expired revision was removed, `Ok(false)` if it was already
    /// replaced or absent.
    pub async fn cleanup_expired_revision(
        &self,
        topic: &str,
        observed_revision: u64,
    ) -> Result<bool, BrokerError> {
        let kv = self.require_kv()?;
        let key = topic_key(self.config.table_id, topic);
        let delete = Mutation::delete(key).when(Condition::Revision(observed_revision));
        let batch = guarded_batch(delete, Condition::Any);
        match kv.write_batch(Uuid::new_v4(), &batch).await {
            Ok(_) => Ok(true),
            Err(KvError::Conflict { .. }) => Ok(false),
            Err(e) => Err(e.into()),
        }
    }

    /// Unconditionally upsert or delete (when `payload.is_empty()` or already expired) the retained
    /// message for `topic` using a fresh operation UUID.
    pub async fn put_or_delete(
        &self,
        topic: &str,
        payload: Bytes,
        metadata: MqttRecordMetadata,
    ) -> Result<u64, BrokerError> {
        self.put_or_delete_with_op(Uuid::new_v4(), topic, payload, metadata, unix_now_ms())
            .await
    }

    /// Unconditionally upsert or delete the retained message for `topic` under a caller-supplied
    /// stable `op_id` and `timestamp_ms`.
    pub async fn put_or_delete_with_op(
        &self,
        op_id: Uuid,
        topic: &str,
        payload: Bytes,
        metadata: MqttRecordMetadata,
        timestamp_ms: u64,
    ) -> Result<u64, BrokerError> {
        let started = Instant::now();
        let is_delete =
            payload.is_empty() || metadata.expiry_at_ms.is_some_and(|exp| exp <= timestamp_ms);
        let kv = self.require_kv()?;
        let batch = self.build_batch(topic, payload, metadata, timestamp_ms, Condition::Any)?;
        let res = kv
            .write_batch(op_id, &batch)
            .await
            .map_err(BrokerError::from);
        if let Some(ref m) = self.metrics {
            if is_delete {
                m.mqtt_retained_deletes_total
                    .fetch_add(1, Ordering::Relaxed);
                m.record_mqtt_retained_latency(1, started.elapsed());
            } else {
                m.mqtt_retained_puts_total.fetch_add(1, Ordering::Relaxed);
                m.record_mqtt_retained_latency(0, started.elapsed());
            }
            if res.is_err() {
                m.mqtt_retained_errors_total.fetch_add(1, Ordering::Relaxed);
            }
        }
        res
    }

    /// Observe the generation, not the value: TTL or deletion can hide the latter.
    /// A pre-cutover value with no guard is generation zero. It remains readable, and its
    /// first mutation installs the guard atomically. Old writers must be drained at cutover.
    async fn generation(&self, topic: &str) -> Result<u64, BrokerError> {
        let kv = self.require_kv()?;
        let key = topic_key(self.config.table_id, topic);
        let keys = [key.clone(), generation_key(&key)];
        // Multi-get isn't a snapshot. Recheck a mismatched pair before failing closed.
        for _ in 0..2 {
            let rows = kv.multi_get(&keys).await?;
            match rows.as_slice() {
                [_, None] => return Ok(0),
                [current, Some(guard)]
                    if guard.value.as_ref() == GENERATION_V1
                        && guard.expires_at_ms.is_none()
                        && guard.revision != 0
                        && current
                            .as_ref()
                            .is_none_or(|r| r.revision == guard.revision) =>
                {
                    return Ok(guard.revision);
                }
                _ => continue,
            }
        }
        InternalSnafu {
            message: "inconsistent retained generation",
        }
        .fail()
    }

    /// Prepare a durable [`RetainedIntent`] by observing the topic's current KV generation.
    ///
    /// Callers persist the returned intent before calling [`Self::apply_intent`] so retries after
    /// crashes or lost responses reuse the exact same `(op_id, timestamp_ms, observed_rev)`.
    pub async fn prepare_intent(
        &self,
        topic: &str,
        timestamp_ms: u64,
    ) -> Result<RetainedIntent, BrokerError> {
        let observed_rev = self.generation(topic).await?;
        Ok(RetainedIntent {
            op_id: Uuid::new_v4(),
            timestamp_ms,
            observed_rev,
        })
    }

    /// Apply a previously persisted [`RetainedIntent`] atomically and idempotently.
    ///
    /// - If `intent.op_id` already committed on the owning range, `PartitionStore` returns the
    ///   original revision from its receipt WITHOUT re-mutating the topic (so a newer publish or
    ///   deletion that happened after the original commit is never overwritten or resurrected).
    /// - If `intent.op_id` never committed and another writer already modified the topic, the
    ///   conditional guard returns [`ApplyIntentOutcome::Superseded`] without touching the newer
    ///   state.
    pub async fn apply_intent(
        &self,
        topic: &str,
        payload: Bytes,
        metadata: MqttRecordMetadata,
        intent: &RetainedIntent,
    ) -> Result<ApplyIntentOutcome, BrokerError> {
        let started = Instant::now();
        let is_delete = payload.is_empty()
            || metadata
                .expiry_at_ms
                .is_some_and(|exp| exp <= intent.timestamp_ms);
        let kv = self.require_kv()?;
        let condition = if intent.observed_rev == 0 {
            Condition::Absent
        } else {
            Condition::Revision(intent.observed_rev)
        };
        let batch = self.build_batch(topic, payload, metadata, intent.timestamp_ms, condition)?;
        let res = match kv.write_batch(intent.op_id, &batch).await {
            Ok(rev) => Ok(ApplyIntentOutcome::Applied(rev)),
            Err(e @ KvError::Conflict { .. }) => {
                if let Some(ref m) = self.metrics {
                    m.mqtt_retained_conflicts_total
                        .fetch_add(1, Ordering::Relaxed);
                }
                // The partition can detect a conflict against another write in the same
                // group-commit wave before that write is durable. Don't discard the intent
                // until a durable read confirms a newer generation.
                if self.generation(topic).await? > intent.observed_rev {
                    Ok(ApplyIntentOutcome::Superseded)
                } else {
                    Err(e.into())
                }
            }
            Err(e) => Err(e.into()),
        };
        if let Some(ref m) = self.metrics {
            if is_delete {
                m.mqtt_retained_deletes_total
                    .fetch_add(1, Ordering::Relaxed);
                m.record_mqtt_retained_latency(1, started.elapsed());
            } else {
                m.mqtt_retained_puts_total.fetch_add(1, Ordering::Relaxed);
                m.record_mqtt_retained_latency(0, started.elapsed());
            }
            if res.is_err() {
                m.mqtt_retained_errors_total.fetch_add(1, Ordering::Relaxed);
            }
        }
        res
    }

    /// Open a paginated, backpressure-friendly retained query stream for `filter` using a single
    /// logical `read_time` for expiry filtering.
    ///
    /// Eagerly validates and fetches the first non-empty page (or confirms completion) so callers
    /// like `SUBSCRIBE` can surface shard unavailability before sending `SUBACK`.
    pub async fn open_query_stream(
        self: &Arc<Self>,
        filter: &TopicFilter,
    ) -> Result<RetainedScanStream, BrokerError> {
        self.open_query_stream_at(filter, unix_now_ms()).await
    }

    /// Open a retained query stream pinned to an explicit logical `read_time_ms`.
    pub async fn open_query_stream_at(
        self: &Arc<Self>,
        filter: &TopicFilter,
        read_time_ms: u64,
    ) -> Result<RetainedScanStream, BrokerError> {
        // Verify KV is available before building the stream.
        let _ = self.require_kv()?;
        let plan = plan_filter_query(filter);
        let mut stream = RetainedScanStream::new(self.clone(), filter.clone(), plan, read_time_ms);
        stream.prime_first_page().await?;
        Ok(stream)
    }

    /// Collect all live retained messages matching `filter` (convenience wrapper for tests and
    /// callers that need the full set; `SUBSCRIBE` uses [`Self::open_query_stream`] to stream
    /// pages with backpressure).
    pub async fn query(
        self: &Arc<Self>,
        filter: &TopicFilter,
    ) -> Result<Vec<ResolvedRetained>, BrokerError> {
        self.query_at(filter, unix_now_ms()).await
    }

    /// Collect all live retained messages matching `filter` at `read_time_ms`.
    pub async fn query_at(
        self: &Arc<Self>,
        filter: &TopicFilter,
        read_time_ms: u64,
    ) -> Result<Vec<ResolvedRetained>, BrokerError> {
        let mut stream = self.open_query_stream_at(filter, read_time_ms).await?;
        let mut out = Vec::new();
        while let Some(page) = stream.next_page().await? {
            out.extend(page);
        }
        Ok(out)
    }

    /// Count all live (non-expired) retained records across both normal and `$` namespaces
    /// for `$SYS/broker/retained/count`.
    pub async fn count_live(&self) -> Result<u64, BrokerError> {
        self.count_live_at(unix_now_ms()).await
    }

    /// Count all live retained records at an explicit logical `read_time_ms`.
    pub async fn count_live_at(&self, read_time_ms: u64) -> Result<u64, BrokerError> {
        let kv = self.require_kv()?;
        let limit = self.config.page_limit();
        let mut total = 0u64;

        for namespace in [NS_NORMAL, NS_SYSTEM] {
            let upper = Bytes::from_static(&[0xFF]);
            let mut cursor: Option<Cursor> = None;
            let mut last_seen: Option<Bytes> = None;
            let mut consecutive_stale = 0usize;
            let mut total_stale = 0usize;

            loop {
                let query = build_scan_query(
                    self.config.table_id,
                    namespace,
                    &Bytes::new(),
                    &upper,
                    last_seen.as_ref(),
                    cursor.as_ref(),
                );
                let Some(query) = query else {
                    break;
                };
                match kv.scan(query, limit, cursor.clone()).await {
                    Ok(page) => {
                        consecutive_stale = 0;
                        for (key, rec) in page.rows {
                            last_seen = Some(key.partition.key.clone());
                            if key.row.as_ref() != ROW_CURRENT {
                                continue;
                            }
                            if let Ok(topic) = std::str::from_utf8(&key.partition.key)
                                && let Ok(val) = RetainedRecordValue::decode(rec.value)
                            {
                                let expired = rec
                                    .expires_at_ms
                                    .or(val.metadata.expiry_at_ms)
                                    .is_some_and(|exp| exp <= read_time_ms);
                                if expired {
                                    let _ =
                                        self.cleanup_expired_revision(topic, rec.revision).await;
                                } else {
                                    total = total.saturating_add(1);
                                }
                            }
                        }
                        cursor = page.next;
                        if cursor.is_none() {
                            break;
                        }
                    }
                    Err(KvError::StaleCursor { .. }) => {
                        consecutive_stale += 1;
                        total_stale += 1;
                        if consecutive_stale > MAX_STALE_CURSOR_CONSECUTIVE_RETRIES
                            || total_stale > MAX_STALE_CURSOR_TOTAL_RESTARTS
                        {
                            return Err(BrokerError::from(KvError::StaleCursor {
                                location: snafu::GenerateImplicitData::generate(),
                            }));
                        }
                        cursor = None;
                        tokio::time::sleep(Duration::from_millis(
                            (consecutive_stale as u64).min(5) * 10,
                        ))
                        .await;
                    }
                    Err(e) => return Err(e.into()),
                }
            }
        }
        Ok(total)
    }

    fn build_batch(
        &self,
        topic: &str,
        payload: Bytes,
        metadata: MqttRecordMetadata,
        timestamp_ms: u64,
        condition: Condition,
    ) -> Result<[Mutation; 2], BrokerError> {
        let key = topic_key(self.config.table_id, topic);
        let already_expired = metadata.expiry_at_ms.is_some_and(|exp| exp <= timestamp_ms);
        if payload.is_empty() || already_expired {
            return Ok(guarded_batch(Mutation::delete(key), condition));
        }

        let expiry_at_ms = metadata.expiry_at_ms;
        let encoded = RetainedRecordValue {
            timestamp_ms,
            metadata,
            payload,
        }
        .encode();
        let batch_bytes = estimate_retained_put_wal_bytes(&key, encoded.len());
        if batch_bytes > MAX_WAL_FRAME_BYTES {
            return MessageTooLargeSnafu {
                actual_bytes: batch_bytes,
                max_bytes: MAX_WAL_FRAME_BYTES,
            }
            .fail();
        }

        let mut mutation = Mutation::put(key, encoded);
        if let Some(exp) = expiry_at_ms {
            mutation = mutation.expires_at(exp);
        }
        Ok(guarded_batch(mutation, condition))
    }

    async fn decode_live_record(
        &self,
        topic: &str,
        rec: Record,
        read_time_ms: u64,
    ) -> Result<Option<ResolvedRetained>, BrokerError> {
        let val = RetainedRecordValue::decode(rec.value)?;
        let expired = rec
            .expires_at_ms
            .or(val.metadata.expiry_at_ms)
            .is_some_and(|exp| exp <= read_time_ms);
        if expired {
            if let Err(e) = self.cleanup_expired_revision(topic, rec.revision).await {
                debug!("conditional cleanup of expired retained topic '{topic}' failed: {e}");
            }
            return Ok(None);
        }
        Ok(Some(ResolvedRetained {
            topic: topic.to_string(),
            timestamp_ms: val.timestamp_ms,
            revision: rec.revision,
            payload: val.payload,
            meta: val.metadata,
        }))
    }
}

/// Planned KV access strategy for an MQTT [`TopicFilter`].
#[derive(Debug, Clone, PartialEq, Eq)]
enum FilterPlan {
    Exact {
        topic: String,
    },
    Scan {
        namespace: u16,
        /// Exact parent topic to check before prefix scanning (e.g. `a` for `a/#`).
        exact_parent: Option<String>,
        /// Literal topic prefix for `Scan::Prefix`.
        prefix: Bytes,
        /// Exclusive upper bound used when restarting a scan via `Scan::Range` after `StaleCursor`.
        upper_bound: Bytes,
    },
}

fn plan_filter_query(filter: &TopicFilter) -> FilterPlan {
    if filter.is_exact() {
        return FilterPlan::Exact {
            topic: filter.as_str().to_string(),
        };
    }

    let raw = filter.as_str();
    let namespace = if raw.starts_with('$') {
        NS_SYSTEM
    } else {
        NS_NORMAL
    };
    let levels = filter.levels();
    let first_wild = levels
        .iter()
        .position(|l| l == "+" || l == "#")
        .unwrap_or(0);

    if first_wild == 0 {
        return FilterPlan::Scan {
            namespace,
            exact_parent: None,
            prefix: Bytes::new(),
            upper_bound: Bytes::from_static(&[0xFF]),
        };
    }

    let literal_head = levels[..first_wild].join("/");
    let exact_parent = if levels[first_wild] == "#" && !literal_head.is_empty() {
        Some(literal_head.clone())
    } else {
        None
    };
    let prefix_str = format!("{literal_head}/");
    let prefix = Bytes::from(prefix_str.into_bytes());
    let upper_bound = prefix_end_bytes(&prefix)
        .map(Bytes::from)
        .unwrap_or_else(|| Bytes::from_static(&[0xFF]));

    FilterPlan::Scan {
        namespace,
        exact_parent,
        prefix,
        upper_bound,
    }
}

/// Paginated async stream of live retained messages matching one MQTT [`TopicFilter`].
pub struct RetainedScanStream {
    store: Arc<RetainedStore>,
    filter: TopicFilter,
    read_time_ms: u64,
    state: ScanStreamState,
    prefetched: Option<Vec<ResolvedRetained>>,
}

struct ScanningState {
    namespace: u16,
    exact_parent: Option<String>,
    prefix: Bytes,
    upper_bound: Bytes,
    cursor: Option<Cursor>,
    last_seen: Option<Bytes>,
    started_prefix_scan: bool,
    consecutive_stale: usize,
    total_stale: usize,
}

enum ScanStreamState {
    ExactPending(String),
    Scanning(Box<ScanningState>),
    Done,
}

impl RetainedScanStream {
    fn new(
        store: Arc<RetainedStore>,
        filter: TopicFilter,
        plan: FilterPlan,
        read_time_ms: u64,
    ) -> Self {
        let state = match plan {
            FilterPlan::Exact { topic } => ScanStreamState::ExactPending(topic),
            FilterPlan::Scan {
                namespace,
                exact_parent,
                prefix,
                upper_bound,
            } => ScanStreamState::Scanning(Box::new(ScanningState {
                namespace,
                exact_parent,
                prefix,
                upper_bound,
                cursor: None,
                last_seen: None,
                started_prefix_scan: false,
                consecutive_stale: 0,
                total_stale: 0,
            })),
        };
        Self {
            store,
            filter,
            read_time_ms,
            state,
            prefetched: None,
        }
    }

    async fn prime_first_page(&mut self) -> Result<(), BrokerError> {
        let page = self.fetch_next_page_inner().await?;
        self.prefetched = page;
        Ok(())
    }

    /// Fast-path check for exact/empty `SUBSCRIBE` queries:
    /// - Returns `Some(None)` when the query is already complete with 0 matching items.
    /// - Returns `Some(Some(item))` when the query is already complete with exactly 1 item.
    /// - Returns `None` when multiple items or further KV pages remain (caller streams via worker).
    pub fn take_single_item_if_done(&mut self) -> Option<Option<ResolvedRetained>> {
        if !matches!(self.state, ScanStreamState::Done) {
            return None;
        }
        match &self.prefetched {
            None => Some(None),
            Some(items) if items.is_empty() => {
                self.prefetched = None;
                Some(None)
            }
            Some(items) if items.len() == 1 => {
                let item = self.prefetched.take().and_then(|mut v| v.pop());
                Some(item)
            }
            Some(_) => None,
        }
    }

    /// Fetch the next non-empty page of matching live retained messages, or `Ok(None)` when done.
    pub async fn next_page(&mut self) -> Result<Option<Vec<ResolvedRetained>>, BrokerError> {
        if let Some(page) = self.prefetched.take() {
            return Ok(Some(page));
        }
        self.fetch_next_page_inner().await
    }

    async fn fetch_next_page_inner(
        &mut self,
    ) -> Result<Option<Vec<ResolvedRetained>>, BrokerError> {
        loop {
            match &mut self.state {
                ScanStreamState::Done => return Ok(None),
                ScanStreamState::ExactPending(topic) => {
                    let topic = std::mem::take(topic);
                    self.state = ScanStreamState::Done;
                    if let Some(item) = self.store.get_at(&topic, self.read_time_ms).await? {
                        return Ok(Some(vec![item]));
                    }
                    return Ok(None);
                }
                ScanStreamState::Scanning(scan) => {
                    let ScanningState {
                        namespace,
                        exact_parent,
                        prefix,
                        upper_bound,
                        cursor,
                        last_seen,
                        started_prefix_scan,
                        consecutive_stale,
                        total_stale,
                    } = scan.as_mut();
                    if let Some(parent) = exact_parent.take()
                        && let Some(item) = self.store.get_at(&parent, self.read_time_ms).await?
                    {
                        return Ok(Some(vec![item]));
                    }

                    if *started_prefix_scan && cursor.is_none() && *consecutive_stale == 0 {
                        self.state = ScanStreamState::Done;
                        return Ok(None);
                    }

                    let Some(query) = build_scan_query(
                        self.store.config.table_id,
                        *namespace,
                        prefix,
                        upper_bound,
                        last_seen.as_ref(),
                        cursor.as_ref(),
                    ) else {
                        self.state = ScanStreamState::Done;
                        return Ok(None);
                    };

                    let kv = self.store.require_kv()?;
                    let limit = self.store.config.page_limit();
                    let page_started = Instant::now();
                    match kv.scan(query, limit, cursor.clone()).await {
                        Ok(page) => {
                            if let Some(ref m) = self.store.metrics {
                                if !*started_prefix_scan {
                                    m.mqtt_retained_scans_total.fetch_add(1, Ordering::Relaxed);
                                }
                                m.mqtt_retained_scan_pages_total
                                    .fetch_add(1, Ordering::Relaxed);
                                m.record_mqtt_retained_latency(3, page_started.elapsed());
                            }
                            *started_prefix_scan = true;
                            *consecutive_stale = 0;
                            let mut matched = Vec::new();
                            for (key, rec) in page.rows {
                                *last_seen = Some(key.partition.key.clone());
                                if key.row.as_ref() != ROW_CURRENT {
                                    continue;
                                }
                                let Ok(topic) = std::str::from_utf8(&key.partition.key) else {
                                    continue;
                                };
                                if !self.filter.matches(topic) {
                                    continue;
                                }
                                if let Some(item) = self
                                    .store
                                    .decode_live_record(topic, rec, self.read_time_ms)
                                    .await?
                                {
                                    matched.push(item);
                                }
                            }
                            *cursor = page.next;
                            if cursor.is_none() {
                                self.state = ScanStreamState::Done;
                            }
                            if !matched.is_empty() {
                                return Ok(Some(matched));
                            }
                            // Follow `next` even on an empty page (e.g. non-matching or expired
                            // rows in one range before advancing to the next intersecting range).
                        }
                        Err(KvError::StaleCursor { .. }) => {
                            if let Some(ref m) = self.store.metrics {
                                m.mqtt_retained_stale_cursor_restarts_total
                                    .fetch_add(1, Ordering::Relaxed);
                            }
                            *consecutive_stale += 1;
                            *total_stale += 1;
                            if *consecutive_stale > MAX_STALE_CURSOR_CONSECUTIVE_RETRIES
                                || *total_stale > MAX_STALE_CURSOR_TOTAL_RESTARTS
                            {
                                self.state = ScanStreamState::Done;
                                return Err(BrokerError::from(KvError::StaleCursor {
                                    location: snafu::GenerateImplicitData::generate(),
                                }));
                            }
                            *cursor = None;
                            tokio::time::sleep(Duration::from_millis(
                                (*consecutive_stale as u64).min(5) * 10,
                            ))
                            .await;
                        }
                        Err(e) => {
                            self.state = ScanStreamState::Done;
                            return Err(e.into());
                        }
                    }
                }
            }
        }
    }
}

fn build_scan_query(
    table: TableId,
    namespace: u16,
    prefix: &Bytes,
    upper_bound: &Bytes,
    last_seen: Option<&Bytes>,
    cursor: Option<&Cursor>,
) -> Option<Query> {
    // A cursor is tied to the exact query that produced it. Only change the lower bound
    // after StaleCursor, not at every page boundary (including guard-only pages).
    match cursor {
        Some(Cursor::Local(c)) => return Some(c.query.clone()),
        Some(Cursor::Routed { query, .. }) => return Some(query.clone()),
        None => {}
    }
    match last_seen {
        None => Some(Query {
            table,
            scan: Scan::Prefix {
                namespace,
                prefix: prefix.clone(),
            },
        }),
        Some(prev) => {
            let mut next_start = BytesMut::with_capacity(prev.len() + 1);
            next_start.extend_from_slice(prev);
            next_start.put_u8(0);
            let start = next_start.freeze();
            if start >= *upper_bound {
                return None;
            }
            Some(Query {
                table,
                scan: Scan::Range {
                    namespace,
                    start,
                    end: upper_bound.clone(),
                },
            })
        }
    }
}

/// Compute the exclusive upper bound for a binary prefix scan (lexicographic `+1`).
fn prefix_end_bytes(prefix: &[u8]) -> Option<Vec<u8>> {
    let mut end = prefix.to_vec();
    while let Some(last) = end.pop() {
        if last < 0xFF {
            end.push(last + 1);
            return Some(end);
        }
    }
    None
}

fn unix_now_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis() as u64
}

#[cfg(test)]
mod tests {
    use super::*;
    use broker_kv::{
        Assignment, Partition, PartitionId, PartitionKey, RangePartition,
        control::{PartitionMap, PartitionSpec, Server},
        rpc::{Auth, Dispatch, Operation, Request, Response},
    };
    use object_store::memory::InMemory;
    use partition_server::PartitionStore;
    use slatedb_wal::slatedb::{Db, config::Settings};
    use std::collections::BTreeMap;
    use std::sync::atomic::{AtomicUsize, Ordering};

    const TEST_TABLE: TableId = TableId(1);

    async fn open_in_memory_range(range: RangePartition) -> Arc<PartitionStore> {
        let db = Db::builder(
            format!("ret-test-{}", range.id.0),
            Arc::new(InMemory::new()),
        )
        .with_settings(Settings {
            compactor_options: None,
            garbage_collector_options: None,
            flush_interval: Some(Duration::from_millis(1)),
            ..Default::default()
        })
        .build()
        .await
        .unwrap();
        let store = PartitionStore::from_db(db, range).await.unwrap();
        Arc::new(store)
    }

    /// Multi-range in-memory dispatcher routing across multiple `PartitionStore` instances.
    struct MultiRangeDispatcher {
        stores: BTreeMap<u64, Arc<PartitionStore>>,
    }

    #[async_trait::async_trait]
    impl Dispatch for MultiRangeDispatcher {
        async fn dispatch(&self, req: Request) -> broker_kv::Result<Response> {
            let store = self
                .stores
                .get(&req.assignment.range.id.0)
                .ok_or_else(|| broker_kv::StaleRouteSnafu.build())?;
            match req.op {
                Operation::Get(k) => store.get(&k).await.map(Response::Record),
                Operation::MultiGet { keys, .. } => {
                    store.multi_get(&keys).await.map(Response::Records)
                }
                Operation::Write { id, ops } => {
                    store.write_batch(id, &ops).await.map(Response::Revision)
                }
                Operation::Scan {
                    query,
                    limit,
                    cursor,
                    ..
                } => store
                    .scan(query, limit, cursor.map(|c| Cursor::Local(*c)))
                    .await
                    .map(|p| Response::Page(Box::new(p))),
            }
        }
    }

    async fn build_multi_range_retained(page_items: usize) -> Arc<RetainedStore> {
        // Mirror the exact 4-range layout from docs/plan/partition-layer.md section 7:
        //   101: -inf .. (1, "factory/")
        //   102: (1, "factory/") .. (1, "home/")
        //   103: (1, "home/") .. (1, "vehicle/")
        //   104: (1, "vehicle/") .. +inf   (also covers NS_SYSTEM = 2!)
        let ranges = vec![
            RangePartition {
                id: PartitionId(101),
                table: TEST_TABLE,
                lower: None,
                upper: Some(PartitionKey::new(NS_NORMAL, "factory/")),
            },
            RangePartition {
                id: PartitionId(102),
                table: TEST_TABLE,
                lower: Some(PartitionKey::new(NS_NORMAL, "factory/")),
                upper: Some(PartitionKey::new(NS_NORMAL, "home/")),
            },
            RangePartition {
                id: PartitionId(103),
                table: TEST_TABLE,
                lower: Some(PartitionKey::new(NS_NORMAL, "home/")),
                upper: Some(PartitionKey::new(NS_NORMAL, "vehicle/")),
            },
            RangePartition {
                id: PartitionId(104),
                table: TEST_TABLE,
                lower: Some(PartitionKey::new(NS_NORMAL, "vehicle/")),
                upper: None,
            },
        ];

        let server = Server {
            id: 1,
            incarnation: Uuid::new_v4(),
            endpoint: "127.0.0.1:1".into(),
        };
        let mut map = PartitionMap {
            revision: 1,
            ..Default::default()
        };
        map.servers.insert(1, server.clone());
        let mut specs = Vec::new();
        let mut stores = BTreeMap::new();
        for r in ranges {
            let generation = Uuid::new_v4();
            let id = r.id.0;
            specs.push(PartitionSpec {
                range: r.clone(),
                generation,
                binding: format!("mem://{id}"),
                managed_failover: false,
            });
            map.routes.insert(
                id,
                Assignment {
                    range: r.clone(),
                    generation,
                    server_id: 1,
                    incarnation: server.incarnation,
                    epoch: 1,
                },
            );
            stores.insert(id, open_in_memory_range(r).await);
        }
        map.tables.insert(TEST_TABLE.0, specs);

        let auth = Auth::new("0123456789abcdef0123456789abcdef").unwrap();
        let client = PartitionClient::routed(
            broker_kv::Managers {
                cluster: "test".into(),
                endpoints: vec!["127.0.0.1:1".into()],
            },
            map,
            Some((server, Arc::new(MultiRangeDispatcher { stores }))),
            auth,
            5_000,
        )
        .unwrap();

        RetainedStore::new(
            client,
            RetainedConfig {
                table_id: TEST_TABLE,
                scan_page_items: page_items,
                scan_page_bytes: 1024 * 1024,
            },
        )
    }

    #[test]
    fn filter_plan_handles_exact_parent_plus_hash_and_dollar_isolation() {
        assert_eq!(
            plan_filter_query(&TopicFilter::parse("factory/7/temp").unwrap()),
            FilterPlan::Exact {
                topic: "factory/7/temp".into()
            }
        );
        assert_eq!(
            plan_filter_query(&TopicFilter::parse("factory/#").unwrap()),
            FilterPlan::Scan {
                namespace: NS_NORMAL,
                exact_parent: Some("factory".into()),
                prefix: Bytes::from_static(b"factory/"),
                upper_bound: Bytes::from_static(b"factory0"),
            }
        );
        assert_eq!(
            plan_filter_query(&TopicFilter::parse("factory/+/temp").unwrap()),
            FilterPlan::Scan {
                namespace: NS_NORMAL,
                exact_parent: None,
                prefix: Bytes::from_static(b"factory/"),
                upper_bound: Bytes::from_static(b"factory0"),
            }
        );
        assert_eq!(
            plan_filter_query(&TopicFilter::parse("#").unwrap()),
            FilterPlan::Scan {
                namespace: NS_NORMAL,
                exact_parent: None,
                prefix: Bytes::new(),
                upper_bound: Bytes::from_static(&[0xFF]),
            }
        );
        assert_eq!(
            plan_filter_query(&TopicFilter::parse("$SYS/#").unwrap()),
            FilterPlan::Scan {
                namespace: NS_SYSTEM,
                exact_parent: Some("$SYS".into()),
                prefix: Bytes::from_static(b"$SYS/"),
                upper_bound: Bytes::from_static(b"$SYS0"),
            }
        );
        assert_eq!(
            plan_filter_query(&TopicFilter::parse("/#").unwrap()),
            FilterPlan::Scan {
                namespace: NS_NORMAL,
                exact_parent: None,
                prefix: Bytes::from_static(b"/"),
                upper_bound: Bytes::from_static(b"0"),
            }
        );
    }

    #[tokio::test]
    async fn multi_range_wildcards_parent_case_empty_levels_and_dollar_isolation() {
        let store = build_multi_range_retained(2).await;
        let meta = |qos: u8| MqttRecordMetadata {
            qos,
            retain: true,
            content_type: Some("text/plain".into()),
            user_properties: vec![("k".into(), "v".into())],
            ..Default::default()
        };

        let topics = [
            // Range 101 (< "factory/")
            ("Factory/1/temp", b"upper-case".as_slice(), 1),
            ("a//b", b"empty-mid".as_slice(), 0),
            ("/leading", b"lead-slash".as_slice(), 2),
            ("trailing/", b"trail-slash".as_slice(), 1),
            ("factory", b"parent-in-101".as_slice(), 1),
            // Range 102 ("factory/" .. "home/")
            ("factory/", b"empty-child".as_slice(), 0),
            ("factory/7/temp", b"72F".as_slice(), 1),
            ("factory/8/humidity", b"50%".as_slice(), 0),
            ("factory/9/temp", b"68F".as_slice(), 2),
            // Range 103 ("home/" .. "vehicle/")
            ("home/kitchen/temp", b"21C".as_slice(), 1),
            // Range 104 (>= "vehicle/", includes NS_SYSTEM)
            ("vehicle/v1/speed", b"80".as_slice(), 0),
            ("$SYS/broker/uptime", b"42".as_slice(), 0),
            ("$SYS", b"sys-parent".as_slice(), 0),
        ];

        for (t, p, q) in topics {
            store
                .put_or_delete(t, Bytes::copy_from_slice(p), meta(q))
                .await
                .unwrap();
        }

        // Exact lookup preserves case, metadata, and QoS.
        let got = store.get("Factory/1/temp").await.unwrap().unwrap();
        assert_eq!(got.payload.as_ref(), b"upper-case");
        assert_eq!(got.meta.qos, 1);
        assert_eq!(got.meta.content_type.as_deref(), Some("text/plain"));
        assert!(store.get("factory/1/temp").await.unwrap().is_none());

        // `factory/#` MUST include exact parent `factory` from range 101 AND children from 102!
        let f_hash: Vec<String> = store
            .query(&TopicFilter::parse("factory/#").unwrap())
            .await
            .unwrap()
            .into_iter()
            .map(|r| r.topic)
            .collect();
        assert_eq!(
            f_hash,
            vec![
                "factory",
                "factory/",
                "factory/7/temp",
                "factory/8/humidity",
                "factory/9/temp",
            ]
        );

        // `factory/+/temp` matches only 3-level temp topics in range 102.
        let f_plus: Vec<String> = store
            .query(&TopicFilter::parse("factory/+/temp").unwrap())
            .await
            .unwrap()
            .into_iter()
            .map(|r| r.topic)
            .collect();
        assert_eq!(f_plus, vec!["factory/7/temp", "factory/9/temp"]);

        // `#` covers all non-`$` topics across ranges 101..104, excluding `$SYS*` ([MQTT-4.7.2-1]).
        let all_normal: Vec<String> = store
            .query(&TopicFilter::parse("#").unwrap())
            .await
            .unwrap()
            .into_iter()
            .map(|r| r.topic)
            .collect();
        assert_eq!(all_normal.len(), 11);
        assert!(!all_normal.iter().any(|t| t.starts_with('$')));
        assert!(all_normal.contains(&"a//b".to_string()));
        assert!(all_normal.contains(&"/leading".to_string()));
        assert!(all_normal.contains(&"trailing/".to_string()));

        // `$SYS/#` returns both `$SYS` and `$SYS/broker/uptime` from NS_SYSTEM.
        let sys_all: Vec<String> = store
            .query(&TopicFilter::parse("$SYS/#").unwrap())
            .await
            .unwrap()
            .into_iter()
            .map(|r| r.topic)
            .collect();
        assert_eq!(sys_all, vec!["$SYS", "$SYS/broker/uptime"]);

        // Live count includes both namespaces (11 + 2 = 13).
        assert_eq!(store.count_live().await.unwrap(), 13);

        // Zero-length publish deletes retained record.
        store
            .put_or_delete("factory/7/temp", Bytes::new(), meta(1))
            .await
            .unwrap();
        assert!(store.get("factory/7/temp").await.unwrap().is_none());
        assert_eq!(store.count_live().await.unwrap(), 12);
    }

    #[tokio::test]
    async fn stale_cursor_restarts_without_duplicate_delivery_or_starvation() {
        let store = build_multi_range_retained(1).await;
        let meta = MqttRecordMetadata {
            qos: 1,
            retain: true,
            ..Default::default()
        };
        for i in 0..6 {
            store
                .put_or_delete(
                    &format!("factory/{i}/temp"),
                    Bytes::from(format!("v{i}")),
                    meta.clone(),
                )
                .await
                .unwrap();
        }

        let filter = TopicFilter::parse("factory/#").unwrap();
        let mut stream = store.open_query_stream(&filter).await.unwrap();
        let mut seen = Vec::new();
        let mut step = 0;
        while let Some(page) = stream.next_page().await.unwrap() {
            for item in page {
                seen.push(item.topic);
            }
            // Mutate the SAME range (102) between EVERY page to force StaleCursor on every step!
            if step < 6 {
                store
                    .put_or_delete(
                        "factory/0/temp",
                        Bytes::from(format!("mut-{step}")),
                        meta.clone(),
                    )
                    .await
                    .unwrap();
                step += 1;
            }
        }
        assert_eq!(
            seen,
            vec![
                "factory/0/temp",
                "factory/1/temp",
                "factory/2/temp",
                "factory/3/temp",
                "factory/4/temp",
                "factory/5/temp",
            ]
        );
    }

    #[tokio::test]
    async fn expired_cleanup_is_conditional_and_preserves_racing_publish() {
        let store = build_multi_range_retained(16).await;
        let now = unix_now_ms();
        let expiring_meta = MqttRecordMetadata {
            qos: 1,
            retain: true,
            expiry_at_ms: Some(now + 60_000),
            ..Default::default()
        };
        let old_rev = store
            .put_or_delete("race/topic", Bytes::from_static(b"old"), expiring_meta)
            .await
            .unwrap();

        // Simulate Broker B replacing `race/topic` with a fresh non-expiring retained message
        // while Broker A is about to clean up `old_rev` after observing it expired!
        let fresh_meta = MqttRecordMetadata {
            qos: 1,
            retain: true,
            expiry_at_ms: None,
            ..Default::default()
        };
        let new_rev = store
            .put_or_delete(
                "race/topic",
                Bytes::from_static(b"fresh-from-b"),
                fresh_meta,
            )
            .await
            .unwrap();
        assert!(new_rev > old_rev);

        // Conditional cleanup targeting `old_rev` MUST conflict (return Ok(false)) and leave
        // Broker B's newer value completely intact!
        assert!(
            !store
                .cleanup_expired_revision("race/topic", old_rev)
                .await
                .unwrap()
        );
        let live = store.get("race/topic").await.unwrap().unwrap();
        assert_eq!(live.revision, new_rev);
        assert_eq!(live.payload.as_ref(), b"fresh-from-b");

        // Now verify `get_at` with a future read_time hides an expired record and cleans it up.
        let short_meta = MqttRecordMetadata {
            qos: 0,
            retain: true,
            expiry_at_ms: Some(now + 5_000),
            ..Default::default()
        };
        store
            .put_or_delete("exp/only", Bytes::from_static(b"temp"), short_meta)
            .await
            .unwrap();
        assert!(
            store
                .get_at("exp/only", now + 10_000)
                .await
                .unwrap()
                .is_none()
        );
        // The physical row is gone and its generation advanced:
        assert!(
            store
                .get_at("exp/only", now + 1_000)
                .await
                .unwrap()
                .is_none()
        );
    }

    #[tokio::test]
    async fn durable_intent_prevents_stale_overwrite_and_resurrection() {
        let store = build_multi_range_retained(16).await;
        let meta = MqttRecordMetadata {
            qos: 2,
            retain: true,
            ..Default::default()
        };
        let ts = unix_now_ms();

        // Case 1: Intent commits, response is "lost", another client writes newer value V2,
        // then original intent is retried -> receipt HIT preserves V2!
        let intent1 = store.prepare_intent("intent/t", ts).await.unwrap();
        let rev1 = match store
            .apply_intent(
                "intent/t",
                Bytes::from_static(b"v1"),
                meta.clone(),
                &intent1,
            )
            .await
            .unwrap()
        {
            ApplyIntentOutcome::Applied(r) => r,
            other => panic!("expected Applied, got {other:?}"),
        };
        store
            .put_or_delete("intent/t", Bytes::from_static(b"v2-newer"), meta.clone())
            .await
            .unwrap();
        // Late retry of intent1 returns original rev1 via receipt and MUST NOT overwrite v2-newer!
        assert_eq!(
            store
                .apply_intent(
                    "intent/t",
                    Bytes::from_static(b"v1"),
                    meta.clone(),
                    &intent1
                )
                .await
                .unwrap(),
            ApplyIntentOutcome::Applied(rev1)
        );
        assert_eq!(
            store
                .get("intent/t")
                .await
                .unwrap()
                .unwrap()
                .payload
                .as_ref(),
            b"v2-newer"
        );

        // Case 2: Intent committed, then topic was DELETED, then late retry arrives ->
        // receipt HIT MUST NOT resurrect the deleted topic!
        store
            .put_or_delete("intent/t", Bytes::new(), meta.clone())
            .await
            .unwrap();
        assert_eq!(
            store
                .apply_intent(
                    "intent/t",
                    Bytes::from_static(b"v1"),
                    meta.clone(),
                    &intent1
                )
                .await
                .unwrap(),
            ApplyIntentOutcome::Applied(rev1)
        );
        assert!(store.get("intent/t").await.unwrap().is_none());

        // Case 3: Broker crashed BEFORE intent reached KV; meanwhile another client wrote V3;
        // then retry runs -> generation conflicts -> Superseded, V3 preserved!
        let intent_crashed = store.prepare_intent("intent/t", ts).await.unwrap();
        assert!(intent_crashed.observed_rev > rev1);
        store
            .put_or_delete(
                "intent/t",
                Bytes::from_static(b"v3-concurrent"),
                meta.clone(),
            )
            .await
            .unwrap();
        assert_eq!(
            store
                .apply_intent(
                    "intent/t",
                    Bytes::from_static(b"stale-v0"),
                    meta.clone(),
                    &intent_crashed,
                )
                .await
                .unwrap(),
            ApplyIntentOutcome::Superseded
        );
        assert_eq!(
            store
                .get("intent/t")
                .await
                .unwrap()
                .unwrap()
                .payload
                .as_ref(),
            b"v3-concurrent"
        );
    }

    #[tokio::test]
    async fn pending_intent_cannot_resurrect_an_absent_topic_after_put_delete_or_expiry() {
        let store = build_multi_range_retained(1).await;
        let ts = unix_now_ms();
        let metadata = MqttRecordMetadata {
            retain: true,
            ..Default::default()
        };
        let payload = Bytes::from_static(b"delayed");
        for topic in ["gone", "expired", "$SYS/cleared"] {
            let stale = store.prepare_intent(topic, ts).await.unwrap();
            assert_eq!(stale.observed_rev, 0);
            if topic == "expired" {
                let mut expiring = metadata.clone();
                expiring.expiry_at_ms = Some(ts + 60_000);
                let rev = store
                    .put_or_delete(topic, payload.clone(), expiring)
                    .await
                    .unwrap();
                assert!(store.get_at(topic, ts + 60_001).await.unwrap().is_none());
                assert!(store.generation(topic).await.unwrap() > rev);
            } else {
                if topic == "gone" {
                    store
                        .put_or_delete(topic, payload.clone(), metadata.clone())
                        .await
                        .unwrap();
                }
                store
                    .put_or_delete(topic, Bytes::new(), metadata.clone())
                    .await
                    .unwrap();
            }
            assert_eq!(
                store
                    .apply_intent(topic, payload.clone(), metadata.clone(), &stale)
                    .await
                    .unwrap(),
                ApplyIntentOutcome::Superseded
            );
            assert!(store.get(topic).await.unwrap().is_none());
        }
        assert_eq!(store.count_live().await.unwrap(), 0);
    }

    #[tokio::test]
    async fn guard_pages_are_not_delivered_or_counted_and_preserve_scan_cursors() {
        let store = build_multi_range_retained(1).await;
        // More than the total stale-cursor retry budget even at one row per page.
        for i in 0..70 {
            let payload = if i % 2 == 0 {
                Bytes::new()
            } else {
                Bytes::from_static(b"x")
            };
            store
                .put_or_delete(&format!("factory/{i}"), payload, Default::default())
                .await
                .unwrap();
        }
        let live = store
            .query(&TopicFilter::parse("factory/#").unwrap())
            .await
            .unwrap();
        assert_eq!(live.len(), 35);
        assert!(live.windows(2).all(|pair| pair[0].topic < pair[1].topic));
        assert_eq!(store.count_live().await.unwrap(), 35);
    }

    #[tokio::test]
    async fn unguarded_value_is_readable_and_first_mutation_installs_generation() {
        let store = build_multi_range_retained(1).await;
        let topic = "legacy";
        let ts = unix_now_ms();
        let old = RetainedRecordValue {
            timestamp_ms: ts,
            metadata: Default::default(),
            payload: Bytes::from_static(b"legacy"),
        };
        let key = topic_key(TEST_TABLE, topic);
        store
            .require_kv()
            .unwrap()
            .put(Uuid::new_v4(), key, old.encode())
            .await
            .unwrap();
        assert_eq!(
            store.get(topic).await.unwrap().unwrap().payload,
            old.payload
        );
        let intent = store.prepare_intent(topic, ts).await.unwrap();
        assert_eq!(intent.observed_rev, 0);
        let outcome = store
            .apply_intent(topic, Bytes::new(), old.metadata, &intent)
            .await
            .unwrap();
        let ApplyIntentOutcome::Applied(rev) = outcome else {
            panic!("legacy deletion failed")
        };
        assert_eq!(store.generation(topic).await.unwrap(), rev);
        assert!(store.get(topic).await.unwrap().is_none());
    }

    #[tokio::test]
    async fn retained_wal_budget_includes_guard_at_exact_boundary() {
        let store = build_multi_range_retained(1).await;
        let key = topic_key(TEST_TABLE, "boundary/topic");
        let metadata = MqttRecordMetadata::default();
        let overhead = estimate_retained_put_wal_bytes(&key, 17 + metadata.encode().len());
        let max_payload = MAX_WAL_FRAME_BYTES - overhead;
        store
            .put_or_delete(
                "boundary/topic",
                Bytes::from(vec![1; max_payload]),
                metadata.clone(),
            )
            .await
            .unwrap();
        let err = store
            .put_or_delete(
                "boundary/topic",
                Bytes::from(vec![1; max_payload + 1]),
                metadata,
            )
            .await
            .unwrap_err();
        assert!(
            matches!(err, BrokerError::MessageTooLarge { actual_bytes, .. } if actual_bytes == MAX_WAL_FRAME_BYTES + 1)
        );
    }

    #[tokio::test]
    async fn oversized_batch_is_rejected_before_reaching_slatedb() {
        let store = build_multi_range_retained(16).await;
        let meta = MqttRecordMetadata {
            qos: 1,
            retain: true,
            ..Default::default()
        };
        let huge = Bytes::from(vec![b'x'; MAX_WAL_FRAME_BYTES]);
        let err = store
            .put_or_delete("big/topic", huge, meta.clone())
            .await
            .unwrap_err();
        assert!(matches!(err, BrokerError::MessageTooLarge { .. }));
        // Shard remains completely healthy and usable after invalid oversized input!
        store
            .put_or_delete("big/topic", Bytes::from_static(b"ok"), meta)
            .await
            .unwrap();
        assert_eq!(
            store
                .get("big/topic")
                .await
                .unwrap()
                .unwrap()
                .payload
                .as_ref(),
            b"ok"
        );
    }

    #[tokio::test]
    async fn failed_mid_stream_page_propagates_error_instead_of_partial_results() {
        struct FailSecondScan {
            inner: Arc<PartitionStore>,
            scans: AtomicUsize,
        }
        #[async_trait::async_trait]
        impl Partition for FailSecondScan {
            async fn get(&self, key: &Key) -> broker_kv::Result<Option<Record>> {
                self.inner.get(key).await
            }
            async fn multi_get(&self, keys: &[Key]) -> broker_kv::Result<Vec<Option<Record>>> {
                self.inner.multi_get(keys).await
            }
            async fn write_batch(&self, id: Uuid, ops: &[Mutation]) -> broker_kv::Result<u64> {
                self.inner.write_batch(id, ops).await
            }
            async fn scan(
                &self,
                query: Query,
                limit: PageLimit,
                cursor: Option<Cursor>,
            ) -> broker_kv::Result<broker_kv::Page> {
                if self.scans.fetch_add(1, Ordering::SeqCst) >= 1 {
                    return broker_kv::UnavailableSnafu.fail();
                }
                self.inner.scan(query, limit, cursor).await
            }
        }

        let inner = open_in_memory_range(RangePartition {
            id: PartitionId(1),
            table: TEST_TABLE,
            lower: None,
            upper: None,
        })
        .await;
        let client = PartitionClient::local(Arc::new(FailSecondScan {
            inner,
            scans: AtomicUsize::new(0),
        }));
        let store = RetainedStore::new(
            client,
            RetainedConfig {
                table_id: TEST_TABLE,
                scan_page_items: 1,
                scan_page_bytes: 1024 * 1024,
            },
        );
        let meta = MqttRecordMetadata {
            qos: 0,
            retain: true,
            ..Default::default()
        };
        store
            .put_or_delete("a/1", Bytes::from_static(b"1"), meta.clone())
            .await
            .unwrap();
        store
            .put_or_delete("a/2", Bytes::from_static(b"2"), meta)
            .await
            .unwrap();

        let filter = TopicFilter::parse("a/#").unwrap();
        let mut stream = store.open_query_stream(&filter).await.unwrap();
        assert_eq!(stream.next_page().await.unwrap().unwrap().len(), 1);
        assert!(stream.next_page().await.is_err());
    }
}
