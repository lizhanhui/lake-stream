use std::sync::atomic::Ordering;
use std::time::{Duration, Instant};

use bytes::Bytes;
use partition_client::{
    Condition, Error as KvError, Key, Mutation, PageLimit, Query, Record, Scan,
};
use serde::{Serialize, de::DeserializeOwned};
use tokio::time::{sleep, timeout};
use uuid::Uuid;

use super::{
    Store,
    keys::{self, Group},
};
use crate::{Error, Result};

const MULTI_GET_CHUNK_KEYS: usize = 512;

pub(crate) struct Version<T> {
    pub(crate) value: T,
    pub(crate) rev: u64,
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
    let deadline = Instant::now() + Duration::from_secs(10);
    for i in 0..32u32 {
        crate::dispatch::check_admission()?;
        match f().await {
            Err(Error::Conflict) => {
                if Instant::now() >= deadline {
                    break;
                }
                let jitter = Uuid::new_v4().as_u128() as u64 % (1 << i.min(5));
                sleep(Duration::from_millis(1 + jitter)).await;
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
    pub(super) async fn get_raw_many(&self, keys: &[Key]) -> Result<Vec<Option<Record>>> {
        if keys.is_empty() {
            return Ok(Vec::new());
        }
        if keys.len() == 1 {
            return Ok(vec![
                self.kv
                    .get(&keys[0])
                    .await
                    .map_err(|err| self.translate(err))?,
            ]);
        }
        if keys.len() <= MULTI_GET_CHUNK_KEYS {
            return self
                .kv
                .multi_get(keys)
                .await
                .map_err(|err| self.translate(err));
        }
        let mut out = Vec::with_capacity(keys.len());
        for chunk in keys.chunks(MULTI_GET_CHUNK_KEYS) {
            let records = self
                .kv
                .multi_get(chunk)
                .await
                .map_err(|err| self.translate(err))?;
            out.extend(records);
        }
        Ok(out)
    }

    pub(super) async fn get_many<T: DeserializeOwned>(
        &self,
        keys: impl IntoIterator<Item = Key>,
    ) -> Result<Vec<Option<Version<T>>>> {
        let keys: Vec<Key> = keys.into_iter().collect();
        let records = self.get_raw_many(&keys).await?;
        records
            .into_iter()
            .map(|rec| rec.as_ref().map(Version::decode).transpose())
            .collect()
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

    pub(super) async fn rows_from(
        &self,
        group: &Group,
        prefix: &[u8],
        start_inclusive: Option<&[u8]>,
        items: usize,
    ) -> Result<Vec<(Key, Record)>> {
        let start = match start_inclusive {
            Some(row) => Bytes::copy_from_slice(row),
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
