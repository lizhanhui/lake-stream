//! Shared contract for partition clients and serving engines. No storage dependencies.
pub mod broker;
pub mod control;
pub mod errors;
pub mod fb_codec;
mod model;
pub mod ordered;
pub mod rpc;
#[cfg(test)]
mod tests;

#[allow(
    dead_code,
    unused_imports,
    non_snake_case,
    non_camel_case_types,
    unsafe_op_in_unsafe_fn,
    mismatched_lifetime_syntaxes,
    clippy::all
)]
pub mod fb {
    include!(concat!(env!("OUT_DIR"), "/flatbuffers/mod.rs"));
}

use bytes::Bytes;
pub use errors::*;
pub use model::*;
use serde::{Deserialize, Serialize};
use uuid::Uuid;
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Record {
    pub value: Bytes,
    pub revision: u64,
    /// Absolute Unix milliseconds. None means no expiry.
    pub expires_at_ms: Option<u64>,
}
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum Condition {
    Any,
    Absent,
    Revision(u64),
}
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum MutationAction {
    Put(Bytes),
    Delete,
    /// Read-only precondition evaluated atomically in the group without writing
    /// WAL data bytes or bumping the target key's revision.
    Check,
}
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Mutation {
    pub key: Key,
    pub condition: Condition,
    pub action: MutationAction,
    pub expires_at_ms: Option<u64>,
}
impl Mutation {
    pub fn put(key: Key, value: impl Into<Bytes>) -> Self {
        Self {
            key,
            condition: Condition::Any,
            action: MutationAction::Put(value.into()),
            expires_at_ms: None,
        }
    }
    pub fn delete(key: Key) -> Self {
        Self {
            key,
            condition: Condition::Any,
            action: MutationAction::Delete,
            expires_at_ms: None,
        }
    }
    /// Read-only precondition check (`Condition::Absent` or `Condition::Revision(n)`).
    pub fn check(key: Key, condition: Condition) -> Self {
        Self {
            key,
            condition,
            action: MutationAction::Check,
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
    pub fn is_check(&self) -> bool {
        matches!(self.action, MutationAction::Check)
    }
    pub fn is_delete(&self) -> bool {
        matches!(self.action, MutationAction::Delete)
    }
    pub fn value(&self) -> Option<&Bytes> {
        match &self.action {
            MutationAction::Put(v) => Some(v),
            MutationAction::Delete | MutationAction::Check => None,
        }
    }
}

/// Predicates operate on partition keys within one namespace. The server clips them to
/// its own range. Rows/RowRange select row slices within one atomic group.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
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
    RowRange {
        partition: PartitionKey,
        start: Bytes,
        end: Bytes,
    },
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Query {
    pub table: TableId,
    pub scan: Scan,
}

/// A continuation is meaningful only to the instance that created it.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub enum Cursor {
    Local(LocalCursor),
    Routed {
        assignment: Assignment,
        query: Query,
        read_time: u64,
        local: Option<Box<LocalCursor>>,
    },
}
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct LocalCursor {
    pub instance: Uuid,
    pub revision: u64,
    pub query: Query,
    pub resume: Bytes,
    pub read_time: u64,
}
#[derive(Debug, Serialize, Deserialize)]
pub struct Page {
    pub rows: Vec<(Key, Record)>,
    pub next: Option<Cursor>,
}
#[derive(Clone, Copy, Debug, Serialize, Deserialize)]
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
