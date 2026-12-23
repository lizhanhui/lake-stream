//! Shared contract for partition clients and serving engines. No storage dependencies.
mod model;
pub mod ordered;
#[cfg(test)]
mod tests;
use bytes::Bytes;
pub use model::*;
use snafu::Snafu;
use uuid::Uuid;

#[derive(Debug, Snafu)]
pub enum Error {
    #[snafu(display("invalid KV operation: {reason}"))]
    Invalid { reason: &'static str },
    #[snafu(display("key outside partition {partition:?}"))]
    WrongPartition { partition: PartitionId },
    #[snafu(display("batch spans multiple logical partition keys"))]
    MixedGroups,
    #[snafu(display("conditional mutation conflicted at index {index}"))]
    Conflict { index: usize },
    #[snafu(display("request ID already used for different input"))]
    RequestMismatch,
    #[snafu(display("stale or mismatched scan cursor"))]
    StaleCursor,
    #[snafu(display("partition is closed or requires recovery"))]
    Closed,
    #[snafu(display("invalid persisted KV record: {reason}"))]
    Corrupt { reason: &'static str },
    #[snafu(display("KV storage error: {message}"))]
    Storage { message: String },
}
pub type Result<T> = std::result::Result<T, Error>;
pub fn invalid(reason: &'static str) -> Error {
    Error::Invalid { reason }
}
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Record {
    pub value: Bytes,
    pub revision: u64,
    /// Absolute Unix milliseconds. None means no expiry.
    pub expires_at_ms: Option<u64>,
}
#[derive(Clone, Copy, Debug)]
pub enum Condition {
    Any,
    Absent,
    Revision(u64),
}
#[derive(Clone, Debug)]
pub struct Mutation {
    pub key: Key,
    pub condition: Condition,
    /// None deletes. Empty byte strings are live values.
    pub value: Option<Bytes>,
    pub expires_at_ms: Option<u64>,
}
impl Mutation {
    pub fn put(key: Key, value: impl Into<Bytes>) -> Self {
        Self {
            key,
            condition: Condition::Any,
            value: Some(value.into()),
            expires_at_ms: None,
        }
    }
    pub fn delete(key: Key) -> Self {
        Self {
            key,
            condition: Condition::Any,
            value: None,
            expires_at_ms: None,
        }
    }
    pub fn when(mut self, condition: Condition) -> Self {
        self.condition = condition;
        self
    }
    pub fn expires_at(mut self, unix_ms: u64) -> Self {
        self.expires_at_ms = Some(unix_ms);
        self
    }
}

/// Predicates operate on partition keys within one namespace. The server clips them to
/// its own range. Rows selects a row prefix within one atomic group.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Scan {
    Prefix {
        namespace: u16,
        prefix: Bytes,
    },
    Range {
        namespace: u16,
        start: Bytes,
        end: Bytes,
    },
    Rows {
        partition: PartitionKey,
        prefix: Bytes,
    },
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Query {
    pub table: TableId,
    pub scan: Scan,
}

/// A continuation is meaningful only to the instance that created it.
#[derive(Debug, Clone)]
pub struct Cursor {
    pub instance: Uuid,
    pub revision: u64,
    pub query: Query,
    pub resume: Bytes,
    pub read_time: u64,
}
#[derive(Debug)]
pub struct Page {
    pub rows: Vec<(Key, Record)>,
    pub next: Option<Cursor>,
}
#[derive(Clone, Copy, Debug)]
pub struct PageLimit {
    pub items: usize,
    pub bytes: usize,
}
impl Default for PageLimit {
    fn default() -> Self {
        Self {
            items: 128,
            bytes: 1024 * 1024,
        }
    }
}

/// Internal dispatcher. The client does not own the storage lifecycle.
#[async_trait::async_trait]
pub trait Partition: Send + Sync {
    async fn get(&self, key: &Key) -> Result<Option<Record>>;
    async fn multi_get(&self, keys: &[Key]) -> Result<Vec<Option<Record>>>;
    async fn put(&self, id: Uuid, key: Key, value: Bytes) -> Result<u64> {
        self.write_batch(id, &[Mutation::put(key, value)]).await
    }
    async fn delete(&self, id: Uuid, key: Key) -> Result<u64> {
        self.write_batch(id, &[Mutation::delete(key)]).await
    }
    async fn put_if_absent(&self, id: Uuid, key: Key, value: Bytes) -> Result<u64> {
        self.write_batch(id, &[Mutation::put(key, value).when(Condition::Absent)])
            .await
    }
    async fn compare_and_set(
        &self,
        id: Uuid,
        key: Key,
        revision: u64,
        value: Bytes,
    ) -> Result<u64> {
        self.write_batch(
            id,
            &[Mutation::put(key, value).when(Condition::Revision(revision))],
        )
        .await
    }
    async fn delete_if_version(&self, id: Uuid, key: Key, revision: u64) -> Result<u64> {
        self.write_batch(
            id,
            &[Mutation::delete(key).when(Condition::Revision(revision))],
        )
        .await
    }

    async fn write_batch(&self, id: Uuid, ops: &[Mutation]) -> Result<u64>;
    async fn scan(&self, query: Query, limit: PageLimit, cursor: Option<Cursor>) -> Result<Page>;
}
