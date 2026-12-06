//! In-memory MVCC ordered KV store with optimistic conflict detection for local dev and CI tests.

use std::collections::{BTreeMap, BTreeSet};
use std::ops::Bound;
use std::sync::Arc;

use bytes::Bytes;
use parking_lot::RwLock;

use crate::{ConflictSnafu, KvError, KvPair, KvStore, KvTransaction, KvWriteOp, prefix_end_key};

#[derive(Debug, Clone)]
struct VersionedEntry {
    version: u64,
    value: Option<Bytes>,
}

#[derive(Default)]
struct MemoryInner {
    commit_version: u64,
    /// Map of `key -> (last_commit_version, current_value_or_tombstone)`.
    data: BTreeMap<Vec<u8>, VersionedEntry>,
}

/// Serializable-snapshot in-memory [`KvStore`] supporting ordered scans and optimistic MVCC
/// transactions with read-write and write-write conflict detection.
#[derive(Clone, Default)]
pub struct MemoryKvStore {
    inner: Arc<RwLock<MemoryInner>>,
}

impl MemoryKvStore {
    pub fn new() -> Self {
        Self::default()
    }
}

#[async_trait::async_trait]
impl KvStore for MemoryKvStore {
    async fn get(&self, key: &[u8]) -> Result<Option<Bytes>, KvError> {
        let guard = self.inner.read();
        Ok(guard.data.get(key).and_then(|e| e.value.clone()))
    }

    async fn batch_get(&self, keys: &[Vec<u8>]) -> Result<Vec<KvPair>, KvError> {
        let guard = self.inner.read();
        let mut out = Vec::with_capacity(keys.len());
        for k in keys {
            if let Some(val) = guard.data.get(k).and_then(|e| e.value.clone()) {
                out.push((Bytes::copy_from_slice(k), val));
            }
        }
        Ok(out)
    }

    async fn scan_prefix(&self, prefix: &[u8], limit: u32) -> Result<Vec<KvPair>, KvError> {
        let end = prefix_end_key(prefix).unwrap_or_default();
        self.scan_range(prefix, &end, limit).await
    }

    async fn scan_range(
        &self,
        start_key: &[u8],
        end_key: &[u8],
        limit: u32,
    ) -> Result<Vec<KvPair>, KvError> {
        if limit == 0 {
            return Ok(Vec::new());
        }
        let guard = self.inner.read();
        let lower = Bound::Included(start_key.to_vec());
        let upper = if end_key.is_empty() {
            Bound::Unbounded
        } else {
            Bound::Excluded(end_key.to_vec())
        };
        let mut out = Vec::new();
        for (k, entry) in guard.data.range((lower, upper)) {
            if let Some(ref val) = entry.value {
                out.push((Bytes::copy_from_slice(k), val.clone()));
                if out.len() >= limit as usize {
                    break;
                }
            }
        }
        Ok(out)
    }

    async fn put(&self, key: Vec<u8>, value: Bytes) -> Result<(), KvError> {
        let mut guard = self.inner.write();
        guard.commit_version += 1;
        let ver = guard.commit_version;
        guard.data.insert(
            key,
            VersionedEntry {
                version: ver,
                value: Some(value),
            },
        );
        Ok(())
    }

    async fn delete(&self, key: &[u8]) -> Result<(), KvError> {
        let mut guard = self.inner.write();
        guard.commit_version += 1;
        let ver = guard.commit_version;
        guard.data.insert(
            key.to_vec(),
            VersionedEntry {
                version: ver,
                value: None,
            },
        );
        Ok(())
    }

    async fn write_batch(&self, ops: Vec<KvWriteOp>) -> Result<(), KvError> {
        if ops.is_empty() {
            return Ok(());
        }
        let mut guard = self.inner.write();
        guard.commit_version += 1;
        let ver = guard.commit_version;
        for op in ops {
            match op {
                KvWriteOp::Put { key, value } => {
                    guard.data.insert(
                        key,
                        VersionedEntry {
                            version: ver,
                            value: Some(value),
                        },
                    );
                }
                KvWriteOp::Delete { key } => {
                    guard.data.insert(
                        key,
                        VersionedEntry {
                            version: ver,
                            value: None,
                        },
                    );
                }
            }
        }
        Ok(())
    }

    async fn begin_txn(&self) -> Result<Box<dyn KvTransaction>, KvError> {
        let guard = self.inner.read();
        let snapshot_version = guard.commit_version;
        let snapshot: BTreeMap<Vec<u8>, Bytes> = guard
            .data
            .iter()
            .filter_map(|(k, e)| e.value.clone().map(|v| (k.clone(), v)))
            .collect();
        Ok(Box::new(MemoryKvTxn {
            inner: self.inner.clone(),
            snapshot_version,
            snapshot,
            read_keys: BTreeSet::new(),
            writes: BTreeMap::new(),
        }))
    }
}

struct MemoryKvTxn {
    inner: Arc<RwLock<MemoryInner>>,
    snapshot_version: u64,
    snapshot: BTreeMap<Vec<u8>, Bytes>,
    read_keys: BTreeSet<Vec<u8>>,
    writes: BTreeMap<Vec<u8>, Option<Bytes>>,
}

#[async_trait::async_trait]
impl KvTransaction for MemoryKvTxn {
    async fn get(&mut self, key: &[u8]) -> Result<Option<Bytes>, KvError> {
        if let Some(staged) = self.writes.get(key) {
            return Ok(staged.clone());
        }
        self.read_keys.insert(key.to_vec());
        Ok(self.snapshot.get(key).cloned())
    }

    async fn scan_prefix(&mut self, prefix: &[u8], limit: u32) -> Result<Vec<KvPair>, KvError> {
        if limit == 0 {
            return Ok(Vec::new());
        }
        let end = prefix_end_key(prefix);
        let lower = Bound::Included(prefix.to_vec());
        let upper = match end {
            Some(ref e) => Bound::Excluded(e.clone()),
            None => Bound::Unbounded,
        };

        // Merge snapshot range with staged writes (read-your-own-writes).
        let mut merged: BTreeMap<Vec<u8>, Bytes> = BTreeMap::new();
        for (k, v) in self.snapshot.range((lower.clone(), upper.clone())) {
            merged.insert(k.clone(), v.clone());
        }
        for (k, v) in self.writes.range((lower, upper)) {
            match v {
                Some(val) => {
                    merged.insert(k.clone(), val.clone());
                }
                None => {
                    merged.remove(k);
                }
            }
        }

        let mut out = Vec::new();
        for (k, v) in merged {
            if !self.writes.contains_key(&k) {
                self.read_keys.insert(k.clone());
            }
            out.push((Bytes::from(k), v));
            if out.len() >= limit as usize {
                break;
            }
        }
        Ok(out)
    }

    async fn put(&mut self, key: Vec<u8>, value: Bytes) -> Result<(), KvError> {
        self.writes.insert(key, Some(value));
        Ok(())
    }

    async fn delete(&mut self, key: &[u8]) -> Result<(), KvError> {
        self.writes.insert(key.to_vec(), None);
        Ok(())
    }

    async fn commit(self: Box<Self>) -> Result<(), KvError> {
        if self.writes.is_empty() {
            return Ok(());
        }
        let mut guard = self.inner.write();
        // Validate both read set and write set against concurrent commits since snapshot_version.
        for k in self.read_keys.iter().chain(self.writes.keys()) {
            if let Some(entry) = guard.data.get(k)
                && entry.version > self.snapshot_version
            {
                return ConflictSnafu {
                    message: format!(
                        "key modified concurrently at version {} > snapshot {}",
                        entry.version, self.snapshot_version
                    ),
                }
                .fail();
            }
        }

        guard.commit_version += 1;
        let ver = guard.commit_version;
        for (k, v) in self.writes {
            guard.data.insert(
                k,
                VersionedEntry {
                    version: ver,
                    value: v,
                },
            );
        }
        Ok(())
    }

    async fn rollback(self: Box<Self>) -> Result<(), KvError> {
        Ok(())
    }
}
