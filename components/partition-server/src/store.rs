use super::{codec, storage_error};
use bytes::{Buf, BufMut, Bytes, BytesMut};
use partition_api::*;
use slatedb_wal::slatedb::{
    Db, WriteBatch,
    config::{DurabilityLevel, ReadOptions, ScanOptions},
};
use std::{
    sync::{Arc, RwLock},
    time::{Instant, SystemTime, UNIX_EPOCH},
};
use tokio::sync::{Mutex, MutexGuard};
use uuid::Uuid;

struct State {
    revision: u64,
    closed: bool,
}

/// Serializes the condition check, commit and durability barrier for one range.
pub struct PartitionStore {
    db: Arc<Db>,
    state: Arc<Mutex<State>>,
    pub(crate) grant: Option<Arc<RwLock<Instant>>>,
    instance: Uuid,
    range: RangePartition,
}

fn check_grant(grant: Option<&Arc<RwLock<Instant>>>) -> Result<()> {
    if grant.is_some_and(|until| Instant::now() >= *until.read().unwrap()) {
        return StaleRouteSnafu.fail();
    }
    Ok(())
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
impl PartitionStore {
    pub async fn from_db(db: Db, range: RangePartition) -> Result<Self> {
        let revision = match read(&db, codec::REVISION).await {
            Ok(Some(mut v)) if v.len() == 8 => v.get_u64(),
            Ok(None) => 0,
            other => {
                let _ = db.close().await;
                return Err(other.err().unwrap_or_else(|| {
                    CorruptSnafu {
                        reason: "invalid revision",
                    }
                    .build()
                }));
            }
        };
        Ok(Self {
            db: Arc::new(db),
            state: Arc::new(Mutex::new(State {
                revision,
                closed: false,
            })),
            grant: None,
            instance: Uuid::new_v4(),
            range,
        })
    }
    async fn lock(&self) -> Result<MutexGuard<'_, State>> {
        let state = self.state.lock().await;
        check_grant(self.grant.as_ref())?;
        if state.closed {
            return ClosedSnafu.fail();
        }
        Ok(state)
    }
    pub fn range(&self) -> &RangePartition {
        &self.range
    }
    async fn get_at(&self, key: &Bytes, now: u64) -> Result<Option<Record>> {
        match read(&self.db, key).await? {
            Some(b) => codec::decode(b, now),
            None => Ok(None),
        }
    }
    pub(crate) async fn revision(&self) -> u64 {
        self.state.lock().await.revision
    }
    pub async fn close(&self) -> Result<()> {
        let mut state = self.state.lock().await;
        state.closed = true;
        self.db.close().await.map_err(storage_error)
    }
}

#[async_trait::async_trait]
impl Partition for PartitionStore {
    async fn get(&self, key: &Key) -> Result<Option<Record>> {
        let key = codec::key_bytes(key, &self.range)?;
        let _guard = self.lock().await?;
        self.get_at(&key, now_ms()?).await
    }
    async fn multi_get(&self, keys: &[Key]) -> Result<Vec<Option<Record>>> {
        self.multi_get_at(keys, now_ms()?).await
    }
    /// Request IDs are unique within a logical group. Retry the same mutations in the same order.
    async fn write_batch(&self, id: Uuid, ops: &[Mutation]) -> Result<u64> {
        if id.is_nil() {
            return Err(invalid("nil request ID"));
        }
        let codec::Prepared {
            keys,
            receipt,
            digest,
        } = codec::prepare(id, ops, &self.range)?;
        let mut state = self.state.clone().lock_owned().await;
        check_grant(self.grant.as_ref())?;
        if state.closed {
            return ClosedSnafu.fail();
        }
        if let Some(mut saved) = read(&self.db, &receipt).await? {
            if saved.len() != 40 {
                return CorruptSnafu {
                    reason: "invalid request receipt",
                }
                .fail();
            }
            if saved.split_to(32).as_ref() != digest {
                return RequestMismatchSnafu.fail();
            }
            return Ok(saved.get_u64());
        }
        let now = now_ms()?;
        let revision = state
            .revision
            .checked_add(1)
            .ok_or_else(|| invalid("revision exhausted"))?;
        let mut batch = WriteBatch::new();
        for (index, (op, key)) in ops.iter().zip(keys).enumerate() {
            let allowed = match op.condition {
                Condition::Any => true,
                Condition::Absent => self.get_at(&key, now).await?.is_none(),
                Condition::Revision(n) => {
                    if op.value.is_none() {
                        match read(&self.db, &key).await? {
                            Some(raw) => codec::decode_revision(&raw)? == n,
                            None => false,
                        }
                    } else {
                        self.get_at(&key, now)
                            .await?
                            .is_some_and(|r| r.revision == n)
                    }
                }
            };
            if !allowed {
                return ConflictSnafu { index }.fail();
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
        let grant = self.grant.clone();
        tokio::spawn(async move {
            check_grant(grant.as_ref())?;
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

    async fn scan(&self, query: Query, limit: PageLimit, cursor: Option<Cursor>) -> Result<Page> {
        let local = match cursor {
            None => None,
            Some(Cursor::Local(c)) => Some(c),
            _ => return StaleCursorSnafu.fail(),
        };
        self.scan_at(query, limit, local, now_ms()?).await
    }
}
impl PartitionStore {
    pub(crate) async fn multi_get_at(&self, keys: &[Key], now: u64) -> Result<Vec<Option<Record>>> {
        if keys.len() > codec::MAX_KEYS {
            return Err(invalid("too many keys"));
        }
        let _guard = self.lock().await?;
        let mut result = Vec::with_capacity(keys.len());
        let mut bytes = 0;
        for key in keys {
            let k = codec::key_bytes(key, &self.range)?;
            let record = self.get_at(&k, now).await?;
            bytes += record.as_ref().map_or(0, |r| r.value.len());
            if bytes > 4 * 1024 * 1024 {
                return Err(invalid("multi-get response exceeds 4 MiB"));
            }
            result.push(record);
        }
        Ok(result)
    }
    pub(crate) async fn scan_at(
        &self,
        query: Query,
        limit: PageLimit,
        cursor: Option<LocalCursor>,
        read_time: u64,
    ) -> Result<Page> {
        let span = ordered::bounds(&query, &self.range)?;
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
                    && c.query == query
                    && span.contains(&c.resume) =>
            {
                c
            }
            Some(_) => return StaleCursorSnafu.fail(),
            None => LocalCursor {
                instance: self.instance,
                revision: state.revision,
                resume: span.start,
                query,
                read_time,
            },
        };
        let opts = ScanOptions {
            durability_filter: DurabilityLevel::Remote,
            ..Default::default()
        };
        let mut iter = self
            .db
            .scan_with_options(pos.resume.clone()..span.end.clone(), &opts)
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
                let key = ordered::decode(kv.key.clone())?;
                let cost = kv.key.len() + record.value.len() + 17;
                if rows.len() >= limit.items || cost > remaining {
                    if rows.is_empty() {
                        return Err(invalid("row exceeds page byte budget"));
                    }
                    pos.resume = kv.key;
                    return Ok(Page {
                        rows,
                        next: Some(Cursor::Local(pos)),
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
            next: (pos.resume < span.end).then_some(Cursor::Local(pos)),
        })
    }
}
