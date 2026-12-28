//! Retained message store operations over the partition KV layer.

use std::sync::Arc;
use std::sync::atomic::Ordering;
use std::time::{Duration, Instant};

use broker_core::BrokerContext;
use broker_core::errors::{BrokerError, InternalSnafu, InvalidConfigSnafu, MessageTooLargeSnafu};
use broker_core::metrics::BrokerMetrics;
use broker_core::record_batch::MqttRecordMetadata;
use broker_core::routing::TopicFilter;
use broker_kv::{
    Condition, Cursor, Error as KvError, Mutation, PartitionClient, Record, UnavailableSnafu,
};
use bytes::Bytes;
use log::debug;
use uuid::Uuid;

use super::codec::{
    GENERATION_V1, RetainedRecordValue, estimate_retained_put_wal_bytes, generation_key,
    guarded_batch,
};
use super::scan::{RetainedScanStream, build_scan_query, plan_filter_query};
use super::{
    ApplyIntentOutcome, MAX_STALE_CURSOR_CONSECUTIVE_RETRIES, MAX_STALE_CURSOR_TOTAL_RESTARTS,
    MAX_WAL_FRAME_BYTES, NS_NORMAL, NS_SYSTEM, ROW_CURRENT, ResolvedRetained, RetainedConfig,
    RetainedIntent, topic_key, unix_now_ms,
};

/// MQTT retained message store backed exclusively by the partition KV layer (`PartitionClient`).
pub struct RetainedStore {
    pub(super) kv: Option<PartitionClient>,
    pub(super) config: RetainedConfig,
    pub(super) metrics: Option<Arc<BrokerMetrics>>,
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

    pub(super) fn require_kv(&self) -> Result<&PartitionClient, BrokerError> {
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
    pub(super) async fn generation(&self, topic: &str) -> Result<u64, BrokerError> {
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

    pub(super) async fn decode_live_record(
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
