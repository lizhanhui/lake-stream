use std::sync::atomic::Ordering;
use std::time::Duration;

use broker_kv::{Condition, Error as KvError, Key, Mutation, PageLimit, Query, Record, Scan};
use bytes::Bytes;
use serde::{Serialize, de::DeserializeOwned};
use tokio::time::{sleep, timeout};
use uuid::Uuid;

use super::{
    Store,
    keys::{self, Group},
};
use crate::{Error, Result};

pub(super) struct Version<T> {
    pub value: T,
    pub rev: u64,
}
impl<T: DeserializeOwned> Version<T> {
    pub fn decode(r: &Record) -> Result<Self> {
        let Some((&1, bytes)) = r.value.split_first() else {
            return Err(Error::ServiceUnavailable);
        };
        let value = serde_json::from_slice(bytes).map_err(|_| Error::ServiceUnavailable)?;
        Ok(Self {
            value,
            rev: r.revision,
        })
    }
}

pub(super) fn put(key: Key, value: &impl Serialize, rev: Option<u64>) -> Result<Mutation> {
    let mut data = vec![1];
    serde_json::to_writer(&mut data, value).map_err(|_| Error::InternalFailure)?;
    Ok(Mutation::put(key, data).when(rev.map_or(Condition::Absent, Condition::Revision)))
}
pub(super) fn check(key: Key, rev: u64) -> Mutation {
    Mutation::check(key, Condition::Revision(rev))
}
pub(super) fn delete(key: Key, rev: u64) -> Mutation {
    Mutation::delete(key).when(Condition::Revision(rev))
}

impl Store {
    fn translate(&self, err: KvError) -> Error {
        let counter = match &err {
            KvError::Conflict { .. } => &self.stats.conflicts,
            KvError::StaleCursor { .. } => &self.stats.stale_cursors,
            _ => &self.stats.kv_errors,
        };
        counter.fetch_add(1, Ordering::Relaxed);
        match err {
            KvError::Conflict { .. } | KvError::StaleCursor { .. } => Error::Conflict,
            KvError::MixedGroups { .. }
            | KvError::RequestMismatch { .. }
            | KvError::Invalid { .. } => Error::InternalFailure,
            _ => Error::ServiceUnavailable,
        }
    }
}

pub(super) async fn retry<T, F: Future<Output = Result<T>> + Send>(f: impl Fn() -> F) -> Result<T> {
    for i in 0..12 {
        match f().await {
            Err(Error::Conflict) => {
                sleep(Duration::from_millis(
                    1 + Uuid::new_v4().as_u128() as u64 % (1 << i.min(5)),
                ))
                .await
            }
            result => return result,
        }
    }
    Err(Error::ServiceUnavailable)
}

impl Store {
    pub(super) async fn get<T: DeserializeOwned>(&self, key: Key) -> Result<Option<Version<T>>> {
        self.kv
            .get(&key)
            .await
            .map_err(|err| self.translate(err))?
            .as_ref()
            .map(Version::decode)
            .transpose()
    }
    pub(super) async fn required<T: DeserializeOwned>(&self, key: Key) -> Result<Version<T>> {
        self.get(key).await?.ok_or(Error::Conflict)
    }
    pub(super) async fn commit(&self, ops: &[Mutation]) -> Result<()> {
        let bytes: usize = ops
            .iter()
            .map(|m| {
                m.key.row.len()
                    + 2 * m.key.partition.key.len()
                    + m.value().map_or(0, Bytes::len)
                    + 128
            })
            .sum();
        if ops.len() > 256 || bytes > 512 * 1024 {
            return Err(Error::InternalFailure);
        }
        let id = Uuid::new_v4();
        // Reuse exactly this decision only inside the shortest PS receipt window.
        let write = async {
            for _ in 0..3 {
                self.now()?;
                crate::dispatch::check_admission()?;
                match self.kv.write_batch(id, ops).await {
                    Err(KvError::UnknownOutcome { .. } | KvError::Deadline { .. }) => {
                        self.stats.ambiguous.fetch_add(1, Ordering::Relaxed);
                    }
                    r => return r.map(|_| ()).map_err(|err| self.translate(err)),
                }
            }
            Err(Error::ServiceUnavailable)
        };
        timeout(Duration::from_secs(5), write).await.map_err(|_| {
            self.stats.ambiguous.fetch_add(1, Ordering::Relaxed);
            Error::ServiceUnavailable
        })?
    }
    pub(super) async fn scan(&self, scan: Scan, items: usize) -> Result<Vec<(Key, Record)>> {
        let query = Query {
            table: self.table,
            scan,
        };
        let limit = PageLimit {
            items,
            bytes: 256 * 1024,
        };
        let mut cursor = None;
        for _ in 0..128 {
            let page = self
                .kv
                .scan(query.clone(), limit, cursor)
                .await
                .map_err(|err| self.translate(err))?;
            if !page.rows.is_empty() || page.next.is_none() {
                return Ok(page.rows);
            }
            cursor = page.next;
        }
        Err(Error::ServiceUnavailable)
    }
    pub(super) async fn rows(
        &self,
        group: &Group,
        prefix: &[u8],
        after: Option<&[u8]>,
        items: usize,
    ) -> Result<Vec<(Key, Record)>> {
        let start = match after {
            Some(row) => [row, &[0]].concat().into(),
            None => Bytes::copy_from_slice(prefix),
        };
        let range = Scan::RowRange {
            partition: group.partition.clone(),
            start,
            end: keys::successor(prefix),
        };
        self.scan(range, items).await
    }
}
