//! Stateless Retained message store backed by `KvStore` (with 64 KiB chunking) and an in-memory
//! `RetainedTopicIndex` for fast `+` wildcard matching.

use std::collections::BTreeSet;
use std::sync::Arc;
use std::time::{SystemTime, UNIX_EPOCH};

use broker_core::BrokerContext;
use broker_core::errors::BrokerError;
use broker_core::mesh::MeshMsg;
use broker_core::record_batch::MqttRecordMeta;
use broker_core::routing::TopicFilter;
use bytes::Bytes;
use kv_store::chunk::{delete_chunked_payload, load_chunked_payload, put_chunked_payload};
use parking_lot::RwLock;

use crate::keys::{MqttKeyspace, RetainedMeta};

/// One resolved retained message ready for delivery to a subscribing MQTT client.
#[derive(Debug, Clone)]
pub struct ResolvedRetained {
    pub topic: String,
    pub payload: Bytes,
    pub meta: MqttRecordMeta,
}

/// Manages Retained messages in `KvStore` with exact, `#` prefix scan, and `+` wildcard lookup.
pub struct RetainedStore {
    ctx: Arc<BrokerContext>,
    ks: MqttKeyspace,
    /// Compact RAM set of known retained topic names for fast `+` wildcard queries.
    index: RwLock<BTreeSet<String>>,
}

impl RetainedStore {
    pub fn new(ctx: Arc<BrokerContext>) -> Arc<Self> {
        let ks = MqttKeyspace::new(&ctx.config.cluster_id);
        Arc::new(Self {
            ctx,
            ks,
            index: RwLock::new(BTreeSet::new()),
        })
    }

    /// Hydrate `RetainedTopicIndex` from existing KV keys on broker startup.
    pub async fn hydrate_index(&self) {
        let mut topics = BTreeSet::new();
        for prefix in [
            self.ks.retained_norm_prefix(),
            self.ks.retained_dollar_prefix(),
        ] {
            if let Ok(pairs) = self.ctx.kv.scan_prefix(&prefix, 100_000).await {
                for (k, _) in pairs {
                    if let Some(rest) = k.strip_prefix(prefix.as_slice())
                        && let Ok(topic) = std::str::from_utf8(rest)
                    {
                        topics.insert(topic.to_string());
                    }
                }
            }
        }
        *self.index.write() = topics;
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
        let key = self.ks.retained_key(topic);
        let chunk_prefix = self.ks.retained_chunk_prefix();

        // Clean up any previous chunked payload on overwrite/delete.
        if let Some(old_raw) = self.ctx.kv.get(&key).await?
            && let Some(old_meta) = RetainedMeta::decode(&old_raw)
        {
            let _ =
                delete_chunked_payload(self.ctx.kv.as_ref(), &chunk_prefix, &old_meta.payload_ref)
                    .await;
        }

        if payload.is_empty() {
            self.ctx.kv.delete(&key).await?;
            self.apply_index_change(topic, true);
            self.ctx.mesh.broadcast_peers(&MeshMsg::RetainedChanged {
                topic: topic.to_string(),
                deleted: true,
            });
            return Ok(());
        }

        let payload_ref = put_chunked_payload(self.ctx.kv.as_ref(), &chunk_prefix, payload).await?;
        let record = RetainedMeta {
            timestamp_ms: unix_now_ms(),
            meta,
            payload_ref,
        };
        self.ctx.kv.put(key, record.encode()).await?;
        self.apply_index_change(topic, false);
        self.ctx.mesh.broadcast_peers(&MeshMsg::RetainedChanged {
            topic: topic.to_string(),
            deleted: false,
        });
        Ok(())
    }

    /// Query all non-expired retained messages matching `filter` (`exact`, `#`, or `+` wildcards),
    /// enforcing `[MQTT-4.7.2-1]` `$`-prefix isolation and reassembling chunked payloads.
    pub async fn query(&self, filter: &TopicFilter) -> Result<Vec<ResolvedRetained>, BrokerError> {
        let now_ms = unix_now_ms();
        let raw_entries: Vec<(String, Bytes)> = if filter.is_exact() {
            let key = self.ks.retained_key(filter.as_str());
            match self.ctx.kv.get(&key).await? {
                Some(v) => vec![(filter.as_str().to_string(), v)],
                None => Vec::new(),
            }
        } else if is_pure_prefix_hash(filter) {
            self.scan_prefix_hash(filter).await?
        } else {
            self.query_plus_wildcard(filter).await?
        };

        let chunk_prefix = self.ks.retained_chunk_prefix();
        let mut out = Vec::with_capacity(raw_entries.len());
        for (topic, raw_val) in raw_entries {
            let Some(rec) = RetainedMeta::decode(&raw_val) else {
                continue;
            };
            if rec.meta.expiry_at_ms.is_some_and(|exp_ms| exp_ms <= now_ms) {
                // Lazy expiry pruning.
                let _ = self.ctx.kv.delete(&self.ks.retained_key(&topic)).await;
                let _ =
                    delete_chunked_payload(self.ctx.kv.as_ref(), &chunk_prefix, &rec.payload_ref)
                        .await;
                self.apply_index_change(&topic, true);
                continue;
            }
            let payload =
                load_chunked_payload(self.ctx.kv.as_ref(), &chunk_prefix, &rec.payload_ref).await?;
            out.push(ResolvedRetained {
                topic,
                payload,
                meta: rec.meta,
            });
        }
        Ok(out)
    }

    async fn scan_prefix_hash(
        &self,
        filter: &TopicFilter,
    ) -> Result<Vec<(String, Bytes)>, BrokerError> {
        let raw = filter.as_str();
        let mut results = Vec::new();
        if raw == "#" {
            // Root `#` scans `ret/norm/` ONLY, automatically excluding `$SYS/...` ([MQTT-4.7.2-1]).
            let prefix = self.ks.retained_norm_prefix();
            let pairs = self.ctx.kv.scan_prefix(&prefix, 10_000).await?;
            for (k, v) in pairs {
                if let Some(rest) = k.strip_prefix(prefix.as_slice())
                    && let Ok(topic) = std::str::from_utf8(rest)
                {
                    results.push((topic.to_string(), v));
                }
            }
            return Ok(results);
        }

        // e.g. "sensors/f1/#" -> exact "sensors/f1" + prefix "sensors/f1/"
        let parent = raw.strip_suffix("/#").unwrap_or("");
        if !parent.is_empty() {
            if let Some(v) = self.ctx.kv.get(&self.ks.retained_key(parent)).await? {
                results.push((parent.to_string(), v));
            }
            let scan_prefix = self.ks.retained_prefix_for(&format!("{parent}/"));
            let root_prefix = if parent.starts_with('$') {
                self.ks.retained_dollar_prefix()
            } else {
                self.ks.retained_norm_prefix()
            };
            let pairs = self.ctx.kv.scan_prefix(&scan_prefix, 10_000).await?;
            for (k, v) in pairs {
                if let Some(rest) = k.strip_prefix(root_prefix.as_slice())
                    && let Ok(topic) = std::str::from_utf8(rest)
                {
                    results.push((topic.to_string(), v));
                }
            }
        }
        Ok(results)
    }

    async fn query_plus_wildcard(
        &self,
        filter: &TopicFilter,
    ) -> Result<Vec<(String, Bytes)>, BrokerError> {
        let matched_topics: Vec<String> = {
            let guard = self.index.read();
            guard
                .iter()
                .filter(|t| filter.matches(t))
                .cloned()
                .collect()
        };
        if matched_topics.is_empty() {
            // Fallback full scan if index wasn't hydrated yet (e.g., peer published before sync).
            let prefix = if filter.as_str().starts_with('$') {
                self.ks.retained_dollar_prefix()
            } else {
                self.ks.retained_norm_prefix()
            };
            let pairs = self.ctx.kv.scan_prefix(&prefix, 10_000).await?;
            let mut out = Vec::new();
            for (k, v) in pairs {
                if let Some(rest) = k.strip_prefix(prefix.as_slice())
                    && let Ok(topic) = std::str::from_utf8(rest)
                    && filter.matches(topic)
                {
                    self.apply_index_change(topic, false);
                    out.push((topic.to_string(), v));
                }
            }
            return Ok(out);
        }

        let keys: Vec<Vec<u8>> = matched_topics
            .iter()
            .map(|t| self.ks.retained_key(t))
            .collect();
        let norm_prefix = self.ks.retained_norm_prefix();
        let dollar_prefix = self.ks.retained_dollar_prefix();
        let pairs = self.ctx.kv.batch_get(&keys).await?;
        let mut out = Vec::with_capacity(pairs.len());
        for (k, v) in pairs {
            let topic_bytes = k
                .strip_prefix(norm_prefix.as_slice())
                .or_else(|| k.strip_prefix(dollar_prefix.as_slice()));
            if let Some(tb) = topic_bytes
                && let Ok(t) = std::str::from_utf8(tb)
            {
                out.push((t.to_string(), v));
            }
        }
        Ok(out)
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
