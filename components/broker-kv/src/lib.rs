//! Internal broker state. M1: one externally isolated shard per owning broker.
//! No automatic owner election or remote fallback.
mod codec;
mod storage;
mod store;
#[cfg(test)]
mod tests;

use bytes::Bytes;
use snafu::Snafu;
use uuid::Uuid;

pub use storage::{LocalConfig, OpenMode};
pub use store::BrokerKvStore;

#[derive(Debug, Snafu)]
pub enum Error {
    #[snafu(display("invalid KV operation: {reason}"))]
    Invalid { reason: &'static str },
    #[snafu(display("key belongs to shard {expected}, not local shard {local}"))]
    WrongShard { expected: u32, local: u32 },
    #[snafu(display("conditional mutation conflicted at index {index}"))]
    Conflict { index: usize },
    #[snafu(display("request ID already used for different input"))]
    RequestMismatch,
    #[snafu(display("stale or mismatched scan cursor"))]
    StaleCursor,
    #[snafu(display("KV shard is closed or requires recovery"))]
    Closed,
    #[snafu(display("invalid persisted KV record: {reason}"))]
    Corrupt { reason: &'static str },
    #[snafu(display("KV storage error: {message}"))]
    Storage { message: String },
}
pub type Result<T> = std::result::Result<T, Error>;
fn invalid(reason: &'static str) -> Error {
    Error::Invalid { reason }
}
fn storage_error(error: impl std::fmt::Display) -> Error {
    Error::Storage {
        message: error.to_string(),
    }
}

/// Namespace and physical bytes identify the record. Routing bytes select its shard.
/// Protocol adapters must consistently derive all three from their domain identifier.
#[derive(Clone, Debug)]
pub struct Key {
    pub namespace: u16,
    pub route: Bytes,
    pub key: Bytes,
}
impl Key {
    pub fn new(namespace: u16, route: impl Into<Bytes>, key: impl Into<Bytes>) -> Self {
        Self {
            namespace,
            route: route.into(),
            key: key.into(),
        }
    }
    pub fn shard(&self, count: u32) -> Result<u32> {
        use sha2::{Digest, Sha256};
        if count == 0 || self.route.is_empty() {
            return Err(invalid("missing route or shard count"));
        }
        let hash = Sha256::new()
            .chain_update(self.namespace.to_be_bytes())
            .chain_update(&self.route)
            .finalize();
        Ok(u32::from_be_bytes(hash[..4].try_into().unwrap()) % count)
    }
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

/// In-process continuation. A mutation anywhere on this shard invalidates it.
#[derive(Debug, Clone)]
pub struct Cursor {
    instance: Uuid,
    revision: u64,
    start: Bytes,
    end: Bytes,
    resume: Bytes,
    read_time: u64,
}
#[derive(Debug)]
pub struct Page {
    pub rows: Vec<(Bytes, Record)>,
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
