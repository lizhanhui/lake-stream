//! Stateless Retained message store backed by MySQL / OceanBase (`broker_mqtt_retained`)
//! and an in-memory `RetainedTopicIndex` for fast `+` wildcard matching.

use std::collections::BTreeSet;
use std::sync::Arc;
use std::time::{SystemTime, UNIX_EPOCH};

use broker_core::BrokerContext;
use broker_core::errors::BrokerError;
use broker_core::mesh::MeshMsg;
use broker_core::record_batch::MqttRecordMeta;
use broker_core::routing::TopicFilter;
use bytes::Bytes;
use parking_lot::RwLock;

use crate::store::{MqttStateStore, StoredRetained};

/// One resolved retained message ready for delivery to a subscribing MQTT client.
#[derive(Debug, Clone)]
pub struct ResolvedRetained {
    pub topic: String,
    pub payload: Bytes,
    pub meta: MqttRecordMeta,
}

/// Manages Retained messages in `broker_mqtt_retained` with exact, `#` paginated prefix scan,
/// and `+` wildcard lookup.
pub struct RetainedStore {
    ctx: Arc<BrokerContext>,
    store: MqttStateStore,
    /// Compact RAM set of known retained topic names for fast `+` wildcard queries.
    index: RwLock<BTreeSet<String>>,
}

impl RetainedStore {
    pub fn new(ctx: Arc<BrokerContext>, store: MqttStateStore) -> Arc<Self> {
        Arc::new(Self {
            ctx,
            store,
            index: RwLock::new(BTreeSet::new()),
        })
    }

    /// Hydrate `RetainedTopicIndex` from `broker_mqtt_retained` on broker startup.
    pub async fn hydrate_index(&self) {
        if let Ok(topics) = self.store.list_retained_topics().await {
            let set: BTreeSet<String> = topics.into_iter().collect();
            *self.index.write() = set;
        }
    }

    /// Apply a remote `MeshMsg::RetainedChanged` notification to the local topic index.
    pub fn apply_index_change(&self, topic: &str, deleted: bool) {
        let mut guard = self.index.write();
        if deleted {
            guard.remove(topic);
        } else {
            guard.insert(topic.to_string());
        }
    }

    /// Upsert or delete (when `payload.is_empty()`) a retained message for `topic`.
    pub async fn put_or_delete(
        &self,
        topic: &str,
        payload: Bytes,
        meta: MqttRecordMeta,
    ) -> Result<(), BrokerError> {
        if payload.is_empty() {
            self.store.delete_retained(topic).await?;
            self.apply_index_change(topic, true);
            self.ctx.mesh.broadcast_peers(&MeshMsg::RetainedChanged {
                topic: topic.to_string(),
                deleted: true,
            });
            return Ok(());
        }

        self.store
            .put_retained(topic, unix_now_ms(), &meta, payload.as_ref())
            .await?;
        self.apply_index_change(topic, false);
        self.ctx.mesh.broadcast_peers(&MeshMsg::RetainedChanged {
            topic: topic.to_string(),
            deleted: false,
        });
        Ok(())
    }

    /// Query all non-expired retained messages matching `filter` (`exact`, `#`, or `+` wildcards),
    /// enforcing `[MQTT-4.7.2-1]` `$`-prefix isolation and paginated prefix scans.
    pub async fn query(&self, filter: &TopicFilter) -> Result<Vec<ResolvedRetained>, BrokerError> {
        let now_ms = unix_now_ms();
        let records: Vec<StoredRetained> = if filter.is_exact() {
            self.store
                .get_retained(filter.as_str())
                .await?
                .into_iter()
                .collect()
        } else if is_pure_prefix_hash(filter) {
            self.scan_prefix_hash(filter).await?
        } else {
            self.query_plus_wildcard(filter).await?
        };

        let mut out = Vec::with_capacity(records.len());
        for rec in records {
            if rec.meta.expiry_at_ms.is_some_and(|exp_ms| exp_ms <= now_ms) {
                let _ = self.store.delete_retained(&rec.topic).await;
                self.apply_index_change(&rec.topic, true);
                continue;
            }
            out.push(ResolvedRetained {
                topic: rec.topic,
                payload: rec.payload,
                meta: rec.meta,
            });
        }
        Ok(out)
    }

    async fn scan_prefix_hash(
        &self,
        filter: &TopicFilter,
    ) -> Result<Vec<StoredRetained>, BrokerError> {
        let raw = filter.as_str();
        if raw == "#" {
            return self.store.scan_retained_prefix(false, b"").await;
        }

        let mut results = Vec::new();
        let parent = raw.strip_suffix("/#").unwrap_or("");
        if !parent.is_empty() {
            if let Some(exact) = self.store.get_retained(parent).await? {
                results.push(exact);
            }
            let prefix = format!("{parent}/");
            let is_dollar = parent.starts_with('$');
            let children = self
                .store
                .scan_retained_prefix(is_dollar, prefix.as_bytes())
                .await?;
            results.extend(children);
        }
        Ok(results)
    }

    async fn query_plus_wildcard(
        &self,
        filter: &TopicFilter,
    ) -> Result<Vec<StoredRetained>, BrokerError> {
        let matched_topics: Vec<String> = {
            let guard = self.index.read();
            guard
                .iter()
                .filter(|t| filter.matches(t))
                .cloned()
                .collect()
        };
        if matched_topics.is_empty() {
            let is_dollar = filter.as_str().starts_with('$');
            let all = self.store.scan_retained_prefix(is_dollar, b"").await?;
            let mut out = Vec::new();
            for rec in all {
                if filter.matches(&rec.topic) {
                    self.apply_index_change(&rec.topic, false);
                    out.push(rec);
                }
            }
            return Ok(out);
        }

        self.store.batch_get_retained(&matched_topics).await
    }
}

fn is_pure_prefix_hash(filter: &TopicFilter) -> bool {
    let levels = filter.levels();
    if levels.last().map(String::as_str) != Some("#") {
        return false;
    }
    !levels[..levels.len() - 1].iter().any(|l| l == "+")
}

fn unix_now_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis() as u64
}
