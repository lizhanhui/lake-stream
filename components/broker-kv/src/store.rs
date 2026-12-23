use super::{
    Condition, Cursor, Error, Key, Mutation, Page, PageLimit, Record, Result, codec, invalid,
    storage_error,
};
use bytes::{Buf, BufMut, Bytes, BytesMut};
use slatedb_wal::slatedb::{
    Db, WriteBatch,
    config::{DurabilityLevel, ReadOptions, ScanOptions},
};
use std::{
    sync::Arc,
    time::{SystemTime, UNIX_EPOCH},
};
use tokio::sync::{Mutex, MutexGuard};
use uuid::Uuid;

struct State {
    revision: u64,
    closed: bool,
}

/// Serializes the condition check, commit and durability barrier for one shard.
pub struct BrokerKvStore {
    db: Arc<Db>,
    state: Arc<Mutex<State>>,
    instance: Uuid,
    shard: u32,
    count: u32,
}

fn now_ms() -> Result<u64> {
    Ok(SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_err(storage_error)?
        .as_millis() as u64)
}
async fn read(db: &Db, key: &[u8]) -> Result<Option<Bytes>> {
    let opts = ReadOptions {
        durability_filter: DurabilityLevel::Remote,
        ..Default::default()
    };
    db.get_with_options(key, &opts).await.map_err(storage_error)
}
impl BrokerKvStore {
    pub(crate) async fn from_db(db: Db, shard: u32, count: u32) -> Result<Self> {
        let revision = match read(&db, codec::REVISION).await {
            Ok(Some(mut v)) if v.len() == 8 => v.get_u64(),
            Ok(None) => 0,
            other => {
                let _ = db.close().await;
                return Err(other.err().unwrap_or(Error::Corrupt {
                    reason: "invalid revision",
                }));
            }
        };
        Ok(Self {
            db: Arc::new(db),
            state: Arc::new(Mutex::new(State {
                revision,
                closed: false,
            })),
            instance: Uuid::new_v4(),
            shard,
            count,
        })
    }
    async fn lock(&self) -> Result<MutexGuard<'_, State>> {
        let state = self.state.lock().await;
        if state.closed {
            return Err(Error::Closed);
        }
        Ok(state)
    }
    pub fn shard_id(&self) -> u32 {
        self.shard
    }
    pub async fn get(&self, key: &Key) -> Result<Option<Record>> {
        let key = codec::key_bytes(key, self.shard, self.count)?;
        let _guard = self.lock().await?;
        self.get_at(&key, now_ms()?).await
    }
    async fn get_at(&self, key: &Bytes, now: u64) -> Result<Option<Record>> {
        match read(&self.db, key).await? {
            Some(b) => codec::decode(b, now),
            None => Ok(None),
        }
    }
    pub async fn multi_get(&self, keys: &[Key]) -> Result<Vec<Option<Record>>> {
        if keys.len() > codec::MAX_KEYS {
            return Err(invalid("too many keys"));
        }
        let _guard = self.lock().await?;
        let now = now_ms()?;
        let mut result = Vec::with_capacity(keys.len());
        let mut bytes = 0;
        for key in keys {
            let k = codec::key_bytes(key, self.shard, self.count)?;
            let record = self.get_at(&k, now).await?;
            bytes += record.as_ref().map_or(0, |r| r.value.len());
            if bytes > 4 * 1024 * 1024 {
                return Err(invalid("multi-get response exceeds 4 MiB"));
            }
            result.push(record);
        }
        Ok(result)
    }
    pub async fn put(&self, id: Uuid, key: Key, value: Bytes) -> Result<u64> {
        self.write_batch(id, &[Mutation::put(key, value)]).await
    }
    pub async fn delete(&self, id: Uuid, key: Key) -> Result<u64> {
        self.write_batch(id, &[Mutation::delete(key)]).await
    }
    pub async fn put_if_absent(&self, id: Uuid, key: Key, value: Bytes) -> Result<u64> {
        self.write_batch(id, &[Mutation::put(key, value).when(Condition::Absent)])
            .await
    }
    pub async fn compare_and_set(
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
    pub async fn delete_if_version(&self, id: Uuid, key: Key, revision: u64) -> Result<u64> {
        self.write_batch(
            id,
            &[Mutation::delete(key).when(Condition::Revision(revision))],
        )
        .await
    }

    /// Request IDs are unique within a shard. Retry the same mutations in the same order.
    pub async fn write_batch(&self, id: Uuid, ops: &[Mutation]) -> Result<u64> {
        if id.is_nil() {
            return Err(invalid("nil request ID"));
        }
        let (keys, digest) = codec::prepare(ops, self.shard, self.count)?;
        let mut state = self.state.clone().lock_owned().await;
        if state.closed {
            return Err(Error::Closed);
        }
        let receipt = codec::receipt_key(id);
        if let Some(mut saved) = read(&self.db, &receipt).await? {
            if saved.len() != 40 {
                return Err(Error::Corrupt {
                    reason: "invalid request receipt",
                });
            }
            if saved.split_to(32).as_ref() != digest {
                return Err(Error::RequestMismatch);
            }
            return Ok(saved.get_u64());
        }
        let now = now_ms()?;
        let revision = state
            .revision
            .checked_add(1)
            .ok_or(invalid("revision exhausted"))?;
        let mut batch = WriteBatch::new();
        for (index, (op, key)) in ops.iter().zip(keys).enumerate() {
            let allowed = match op.condition {
                Condition::Any => true,
                Condition::Absent => self.get_at(&key, now).await?.is_none(),
                Condition::Revision(n) => self
                    .get_at(&key, now)
                    .await?
                    .is_some_and(|r| r.revision == n),
            };
            if !allowed {
                return Err(Error::Conflict { index });
            }
            match &op.value {
                Some(v) => batch.put_bytes(key, codec::encode(v, revision, op.expires_at_ms)),
                None => batch.delete(&key),
            }
        }
        batch.put(codec::REVISION, revision.to_be_bytes());
        let mut result = BytesMut::with_capacity(40);
        result.extend_from_slice(&digest);
        result.put_u64(revision);
        batch.put_bytes(receipt, result.freeze());
        // Keep the lock through the durability barrier even if the RPC caller disappears.
        let db = self.db.clone();
        tokio::spawn(async move {
            state.closed = true;
            db.write(batch)
                .await
                .map_err(storage_error)?
                .await_durable()
                .await
                .map_err(storage_error)?;
            state.revision = revision;
            state.closed = false;
            Ok(revision)
        })
        .await
        .map_err(storage_error)?
    }

    pub async fn scan_prefix(
        &self,
        namespace: u16,
        prefix: &[u8],
        limit: PageLimit,
        cursor: Option<Cursor>,
    ) -> Result<Page> {
        if prefix.len() > codec::MAX_KEY_BYTES {
            return Err(invalid("oversized prefix"));
        }
        let start = codec::physical(namespace, prefix);
        let end = codec::successor(start.to_vec());
        self.scan(start, end, limit, cursor).await
    }
    /// Return keys in [start,end) on this shard only.
    pub async fn scan_range(
        &self,
        namespace: u16,
        start: &[u8],
        end: &[u8],
        limit: PageLimit,
        cursor: Option<Cursor>,
    ) -> Result<Page> {
        if start >= end || start.len().max(end.len()) > codec::MAX_KEY_BYTES {
            return Err(invalid("invalid scan range"));
        }
        self.scan(
            codec::physical(namespace, start),
            codec::physical(namespace, end),
            limit,
            cursor,
        )
        .await
    }
    async fn scan(
        &self,
        start: Bytes,
        end: Bytes,
        limit: PageLimit,
        cursor: Option<Cursor>,
    ) -> Result<Page> {
        if !(1..=codec::MAX_KEYS).contains(&limit.items)
            || !(1..=4 * 1024 * 1024).contains(&limit.bytes)
        {
            return Err(invalid("invalid scan limits"));
        }
        let state = self.lock().await?;
        let mut pos = match cursor {
            Some(c)
                if c.instance == self.instance
                    && c.revision == state.revision
                    && c.start == start
                    && c.end == end =>
            {
                c
            }
            Some(_) => return Err(Error::StaleCursor),
            None => Cursor {
                instance: self.instance,
                revision: state.revision,
                resume: start.clone(),
                start,
                end,
                read_time: now_ms()?,
            },
        };
        let opts = ScanOptions {
            durability_filter: DurabilityLevel::Remote,
            ..Default::default()
        };
        let mut iter = self
            .db
            .scan_with_options(pos.resume.clone()..pos.end.clone(), &opts)
            .await
            .map_err(storage_error)?;
        let mut rows = Vec::new();
        let mut remaining = limit.bytes;
        // Bound examined entries even when a prefix consists entirely of expired records.
        for _ in 0..codec::MAX_KEYS {
            let Some(kv) = iter.next().await.map_err(storage_error)? else {
                return Ok(Page { rows, next: None });
            };
            if let Some(record) = codec::decode(kv.value, pos.read_time)? {
                let key = kv.key.slice(4..);
                let cost = key.len() + record.value.len() + 17;
                if rows.len() >= limit.items || cost > remaining {
                    if rows.is_empty() {
                        return Err(invalid("row exceeds page byte budget"));
                    }
                    pos.resume = kv.key;
                    return Ok(Page {
                        rows,
                        next: Some(pos),
                    });
                }
                remaining -= cost;
                rows.push((key, record));
            }
            let mut resume = BytesMut::from(kv.key.as_ref());
            resume.put_u8(0);
            pos.resume = resume.freeze();
        }
        Ok(Page {
            rows,
            next: Some(pos),
        })
    }
    pub async fn close(&self) -> Result<()> {
        let mut state = self.state.lock().await;
        state.closed = true;
        self.db.close().await.map_err(storage_error)
    }
}
