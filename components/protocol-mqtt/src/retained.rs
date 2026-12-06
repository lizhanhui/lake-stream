//! Stateless Retained message store backed by `KvStore` (with 64 KiB chunking) and an in-memory
//! `RetainedTopicIndex` for fast `+` wildcard matching, using paginated scans with no hard cutoff.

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
use kv_store::{KvError, KvPair, KvStore, prefix_end_key};
use parking_lot::RwLock;

use crate::keys::{MqttKeyspace, RetainedMeta};

const RETAINED_SCAN_PAGE_SIZE: u32 = 1024;
const RETAINED_BATCH_GET_SIZE: usize = 512;

/// One resolved retained message ready for delivery to a subscribing MQTT client.
#[derive(Debug, Clone)]
pub struct ResolvedRetained {
    pub topic: String,
    pub payload: Bytes,
    pub meta: MqttRecordMeta,
}

/// Paginated lexicographic prefix scan over `kv` with no upper count cutoff.
pub async fn scan_all_prefix(
    kv: &dyn KvStore,
    prefix: &[u8],
    page_size: u32,
) -> Result<Vec<KvPair>, KvError> {
    let end = prefix_end_key(prefix).unwrap_or_default();
    let page = page_size.max(1);
    let mut start = prefix.to_vec();
    let mut all = Vec::new();
    loop {
        let batch = kv.scan_range(&start, &end, page).await?;
        let count = batch.len();
        if count == 0 {
            break;
        }
        let mut next_start = batch.last().unwrap().0.to_vec();
        next_start.push(0);
        all.extend(batch);
        if count < page as usize {
            break;
        }
        start = next_start;
    }
    Ok(all)
}

/// Manages Retained messages in `KvStore` with exact, `#` paginated prefix scan, and `+` wildcard lookup.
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

    /// Hydrate `RetainedTopicIndex` from all existing KV keys on broker startup (paginated).
    pub async fn hydrate_index(&self) {
        let mut topics = BTreeSet::new();
        for prefix in [
            self.ks.retained_norm_prefix(),
            self.ks.retained_dollar_prefix(),
        ] {
            if let Ok(pairs) =
                scan_all_prefix(self.ctx.kv.as_ref(), &prefix, RETAINED_SCAN_PAGE_SIZE).await
            {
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

        let old_ref = self
            .ctx
            .kv
            .get(&key)
            .await?
            .and_then(|raw| RetainedMeta::decode(&raw))
            .map(|m| m.payload_ref);

        if payload.is_empty() {
            self.ctx.kv.delete(&key).await?;
            if let Some(prev) = old_ref {
                let _ = delete_chunked_payload(self.ctx.kv.as_ref(), &chunk_prefix, &prev).await;
            }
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
            payload_ref: payload_ref.clone(),
        };
        if let Err(e) = self.ctx.kv.put(key, record.encode()).await {
            let _ = delete_chunked_payload(self.ctx.kv.as_ref(), &chunk_prefix, &payload_ref).await;
            return Err(e.into());
        }
        if let Some(prev) = old_ref {
            let _ = delete_chunked_payload(self.ctx.kv.as_ref(), &chunk_prefix, &prev).await;
        }
        self.apply_index_change(topic, false);
        self.ctx.mesh.broadcast_peers(&MeshMsg::RetainedChanged {
            topic: topic.to_string(),
            deleted: false,
        });
        Ok(())
    }

    /// Query all non-expired retained messages matching `filter` (`exact`, `#`, or `+` wildcards),
    /// enforcing `[MQTT-4.7.2-1]` `$`-prefix isolation, paginated scanning, and chunk reassembly.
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
            let prefix = self.ks.retained_norm_prefix();
            let pairs =
                scan_all_prefix(self.ctx.kv.as_ref(), &prefix, RETAINED_SCAN_PAGE_SIZE).await?;
            for (k, v) in pairs {
                if let Some(rest) = k.strip_prefix(prefix.as_slice())
                    && let Ok(topic) = std::str::from_utf8(rest)
                {
                    results.push((topic.to_string(), v));
                }
            }
            return Ok(results);
        }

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
            let pairs =
                scan_all_prefix(self.ctx.kv.as_ref(), &scan_prefix, RETAINED_SCAN_PAGE_SIZE)
                    .await?;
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
            let prefix = if filter.as_str().starts_with('$') {
                self.ks.retained_dollar_prefix()
            } else {
                self.ks.retained_norm_prefix()
            };
            let pairs =
                scan_all_prefix(self.ctx.kv.as_ref(), &prefix, RETAINED_SCAN_PAGE_SIZE).await?;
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

        let norm_prefix = self.ks.retained_norm_prefix();
        let dollar_prefix = self.ks.retained_dollar_prefix();
        let mut out = Vec::with_capacity(matched_topics.len());
        for chunk in matched_topics.chunks(RETAINED_BATCH_GET_SIZE) {
            let keys: Vec<Vec<u8>> = chunk.iter().map(|t| self.ks.retained_key(t)).collect();
            let pairs = self.ctx.kv.batch_get(&keys).await?;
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

#[cfg(test)]
mod tests {
    use super::*;
    use kv_store::KvWriteOp;
    use kv_store::memory::MemoryKvStore;

    #[tokio::test]
    async fn paginated_prefix_scan_returns_all_keys_beyond_page_cap() {
        let kv = MemoryKvStore::new();
        let total = 2_500usize;
        let ops: Vec<KvWriteOp> = (0..total)
            .map(|i| KvWriteOp::Put {
                key: format!("ret/norm/t/{i:05}").into_bytes(),
                value: Bytes::from_static(b"v"),
            })
            .collect();
        kv.write_batch(ops).await.unwrap();
        // Also insert an out-of-prefix key to verify upper bound isolation.
        kv.put(b"ret/other/x".to_vec(), Bytes::from_static(b"x"))
            .await
            .unwrap();

        let scanned = scan_all_prefix(&kv, b"ret/norm/", 128).await.unwrap();
        assert_eq!(scanned.len(), total);
    }
}
