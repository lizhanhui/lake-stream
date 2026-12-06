//! Pluggable ordered transactional KV store abstraction for stateless `lake-broker` state.
//!
//! Provides:
//! - [`KvStore`] and [`KvTransaction`] traits with ordered prefix/range scans and optimistic MVCC
//! - [`memory::MemoryKvStore`]: deterministic MVCC `BTreeMap` engine for local dev and CI tests
//! - [`tikv::TikvStore`]: production TiKV backend over `tikv-client` (behind `tikv` default feature)
//! - [`chunk`]: 64 KiB payload chunking helpers supporting MQTT payloads up to 256 MiB

pub mod chunk;
pub mod memory;
#[cfg(feature = "tikv")]
pub mod tikv;

#[cfg(test)]
mod tests;

use bytes::Bytes;
use snafu::{Location, Snafu};
use snafu_virtstack::stack_trace_debug;

/// Domain error type for [`KvStore`] and [`KvTransaction`] operations.
#[derive(Snafu)]
#[snafu(visibility(pub))]
#[stack_trace_debug]
pub enum KvError {
    #[snafu(display("transaction conflict: {message}"))]
    Conflict {
        message: String,
        #[snafu(implicit)]
        location: Location,
    },

    #[snafu(display("invalid kv argument: {message}"))]
    InvalidArgument {
        message: String,
        #[snafu(implicit)]
        location: Location,
    },

    #[snafu(display("corrupt kv payload: {message}"))]
    CorruptData {
        message: String,
        #[snafu(implicit)]
        location: Location,
    },

    #[snafu(display("kv backend error: {message}"))]
    Backend {
        message: String,
        #[snafu(implicit)]
        location: Location,
    },
}

impl KvError {
    /// Returns `true` if this error represents an optimistic/pessimistic transaction write conflict
    /// that is safe to retry.
    pub fn is_conflict(&self) -> bool {
        matches!(self, KvError::Conflict { .. })
    }
}

/// Ordered key-value pair returned from [`KvStore::batch_get`], [`KvStore::scan_prefix`],
/// or [`KvStore::scan_range`].
pub type KvPair = (Bytes, Bytes);

/// Single write operation for [`KvStore::write_batch`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum KvWriteOp {
    Put { key: Vec<u8>, value: Bytes },
    Delete { key: Vec<u8> },
}

/// Compute the exclusive upper bound for a lexicographic prefix scan over `prefix`.
///
/// Returns `None` if `prefix` is empty or consists solely of `0xFF` bytes (meaning unbounded tail).
pub fn prefix_end_key(prefix: &[u8]) -> Option<Vec<u8>> {
    let mut end = prefix.to_vec();
    while let Some(last) = end.pop() {
        if last < u8::MAX {
            end.push(last + 1);
            return Some(end);
        }
    }
    None
}

/// Ordered transactional key-value store.
#[async_trait::async_trait]
pub trait KvStore: Send + Sync + 'static {
    /// Point lookup for a single key.
    async fn get(&self, key: &[u8]) -> Result<Option<Bytes>, KvError>;

    /// Batch point lookup returning found `(key, value)` pairs.
    async fn batch_get(&self, keys: &[Vec<u8>]) -> Result<Vec<KvPair>, KvError>;

    /// Ordered lexicographic scan of keys starting with `prefix`, returning at most `limit` pairs.
    async fn scan_prefix(&self, prefix: &[u8], limit: u32) -> Result<Vec<KvPair>, KvError>;

    /// Ordered lexicographic scan over `[start_key, end_key)` (empty `end_key` means unbounded),
    /// returning at most `limit` pairs.
    async fn scan_range(
        &self,
        start_key: &[u8],
        end_key: &[u8],
        limit: u32,
    ) -> Result<Vec<KvPair>, KvError>;

    /// Single-key put.
    async fn put(&self, key: Vec<u8>, value: Bytes) -> Result<(), KvError>;

    /// Single-key delete.
    async fn delete(&self, key: &[u8]) -> Result<(), KvError>;

    /// Atomic multi-key write batch.
    async fn write_batch(&self, ops: Vec<KvWriteOp>) -> Result<(), KvError>;

    /// Begin a read-write MVCC transaction.
    async fn begin_txn(&self) -> Result<Box<dyn KvTransaction>, KvError>;
}

/// Read-write MVCC transaction with snapshot reads, read-your-own-writes, and conflict detection.
#[async_trait::async_trait]
pub trait KvTransaction: Send {
    /// Read a key at the transaction snapshot (observing prior uncommitted writes in this txn).
    async fn get(&mut self, key: &[u8]) -> Result<Option<Bytes>, KvError>;

    /// Scan keys starting with `prefix` at the transaction snapshot (observing local writes).
    async fn scan_prefix(&mut self, prefix: &[u8], limit: u32) -> Result<Vec<KvPair>, KvError>;

    /// Buffer a put for `key`.
    async fn put(&mut self, key: Vec<u8>, value: Bytes) -> Result<(), KvError>;

    /// Buffer a delete for `key`.
    async fn delete(&mut self, key: &[u8]) -> Result<(), KvError>;

    /// Atomically validate and commit all buffered writes, returning [`KvError::Conflict`] on
    /// write-write or read-write conflict.
    async fn commit(self: Box<Self>) -> Result<(), KvError>;

    /// Abort and discard buffered writes.
    async fn rollback(self: Box<Self>) -> Result<(), KvError>;
}
