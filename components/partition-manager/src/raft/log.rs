use super::C;
use openraft::{
    OptionalSend,
    entry::RaftEntry,
    storage::{IOFlushed, LogState, RaftLogReader, RaftLogStorage},
    type_config::alias::{EntryOf, LogIdOf, VoteOf},
};
use rocksdb::{DB, Direction, IteratorMode, WriteBatch, WriteOptions};
use serde::{Serialize, de::DeserializeOwned};
use std::{
    fmt::Debug,
    io,
    ops::{Bound, RangeBounds},
    sync::Arc,
};

#[derive(Clone)]
pub struct Disk(pub Arc<DB>);
impl Disk {
    pub fn read<T: DeserializeOwned>(&self, key: &[u8]) -> io::Result<Option<T>> {
        self.0
            .get(key)
            .map_err(io::Error::other)?
            .map(|v| serde_json::from_slice(&v).map_err(io::Error::other))
            .transpose()
    }
    pub async fn write(&self, batch: WriteBatch) -> io::Result<()> {
        let db = self.0.clone();
        tokio::task::spawn_blocking(move || {
            let mut opts = WriteOptions::default();
            opts.set_sync(true);
            db.write_opt(batch, &opts).map_err(io::Error::other)
        })
        .await
        .map_err(io::Error::other)?
    }
    pub async fn write_nosync(&self, batch: WriteBatch) -> io::Result<()> {
        let db = self.0.clone();
        tokio::task::spawn_blocking(move || {
            let mut opts = WriteOptions::default();
            opts.set_sync(false);
            db.write_opt(batch, &opts).map_err(io::Error::other)
        })
        .await
        .map_err(io::Error::other)?
    }
    pub async fn flush_wal(&self) -> io::Result<()> {
        let db = self.0.clone();
        tokio::task::spawn_blocking(move || db.flush_wal(true).map_err(io::Error::other))
            .await
            .map_err(io::Error::other)?
    }
    pub async fn put<T: Serialize + Sync>(&self, key: &[u8], value: &T) -> io::Result<()> {
        let mut batch = WriteBatch::default();
        batch.put(key, serde_json::to_vec(value)?);
        self.write(batch).await
    }
}
// Only L-prefixed records are log entries. M is the exclusive upper bound.
fn key(index: u64) -> [u8; 9] {
    let mut k = [b'L'; 9];
    k[1..].copy_from_slice(&index.to_be_bytes());
    k
}
impl RaftLogReader<C> for Disk {
    async fn try_get_log_entries<R: RangeBounds<u64> + Clone + Debug + OptionalSend>(
        &mut self,
        range: R,
    ) -> io::Result<Vec<EntryOf<C>>> {
        let start = match range.start_bound() {
            Bound::Included(i) => *i,
            Bound::Excluded(i) => i.saturating_add(1),
            Bound::Unbounded => 0,
        };
        let mut entries = vec![];
        for item in self
            .0
            .iterator(IteratorMode::From(&key(start), Direction::Forward))
        {
            let (k, v) = item.map_err(io::Error::other)?;
            if !k.starts_with(b"L") {
                break;
            }
            let e: EntryOf<C> = serde_json::from_slice(&v)?;
            if !range.contains(&e.index()) {
                break;
            }
            entries.push(e);
        }
        Ok(entries)
    }
    async fn read_vote(&mut self) -> io::Result<Option<VoteOf<C>>> {
        self.read(b"vote")
    }
}
impl RaftLogStorage<C> for Disk {
    type LogReader = Self;
    async fn get_log_state(&mut self) -> io::Result<LogState<C>> {
        let last_purged_log_id = self.read(b"purged")?;
        let last = self
            .0
            .iterator(IteratorMode::From(b"M", Direction::Reverse))
            .next()
            .transpose()
            .map_err(io::Error::other)?;
        let last_log_id = match last {
            Some((k, v)) if k.starts_with(b"L") => {
                Some(serde_json::from_slice::<EntryOf<C>>(&v)?.log_id())
            }
            _ => last_purged_log_id,
        };
        Ok(LogState {
            last_purged_log_id,
            last_log_id,
        })
    }
    async fn get_log_reader(&mut self) -> Self {
        self.clone()
    }
    async fn save_vote(&mut self, v: &VoteOf<C>) -> io::Result<()> {
        self.put(b"vote", v).await
    }
    async fn save_committed(&mut self, v: Option<LogIdOf<C>>) -> io::Result<()> {
        self.put(b"committed", &v).await
    }
    async fn read_committed(&mut self) -> io::Result<Option<LogIdOf<C>>> {
        Ok(self.read(b"committed")?.flatten())
    }
    async fn append<I>(&mut self, entries: I, callback: IOFlushed<C>) -> io::Result<()>
    where
        I: IntoIterator<Item = EntryOf<C>> + OptionalSend,
        I::IntoIter: OptionalSend,
    {
        let mut batch = WriteBatch::default();
        for e in entries {
            batch.put(key(e.index()), serde_json::to_vec(&e)?);
        }
        let result = self.write(batch).await;
        callback.io_completed(
            result
                .as_ref()
                .map(|_| ())
                .map_err(|e| io::Error::other(e.to_string())),
        );
        result
    }
    async fn truncate_after(&mut self, id: Option<LogIdOf<C>>) -> io::Result<()> {
        let start = match id {
            Some(id) => match id.index().checked_add(1) {
                Some(i) => i,
                None => return Ok(()),
            },
            None => 0,
        };
        let mut batch = WriteBatch::default();
        batch.delete_range(key(start).as_slice(), b"M");
        self.write(batch).await
    }
    async fn purge(&mut self, id: LogIdOf<C>) -> io::Result<()> {
        let mut batch = WriteBatch::default();
        batch.put(b"purged", serde_json::to_vec(&id)?);
        batch.delete_range(b"L".as_slice(), &key(id.index()));
        batch.delete(key(id.index()));
        self.write(batch).await
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::raft::state::Machine;
    use openraft::{
        StorageError,
        testing::log::{StoreBuilder, Suite},
        type_config::TypeConfigExt,
    };
    use tempfile::TempDir;

    struct Builder;
    impl StoreBuilder<C, Disk, Machine, TempDir> for Builder {
        async fn build(&self) -> Result<(TempDir, Disk, Machine), StorageError<C>> {
            let dir = TempDir::new().unwrap();
            let db = Disk(Arc::new(DB::open_default(dir.path()).unwrap()));
            let machine = Machine::new(
                db.clone(),
                "test".into(),
                partition_api::broker::BrokerPolicy::default(),
                dir.path().join("snapshots"),
                Arc::new(crate::health::PmMetrics::default()),
            )
            .unwrap();
            Ok((dir, db, machine))
        }
    }
    #[test]
    fn openraft_storage_contract() {
        C::run(async { Suite::test_all(Builder).await.unwrap() });
    }
}
