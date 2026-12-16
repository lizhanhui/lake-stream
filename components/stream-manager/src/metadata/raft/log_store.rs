use std::fmt::Debug;
use std::io;
use std::ops::{Bound, RangeBounds};
use std::sync::Arc;

use openraft::entry::RaftEntry;
use openraft::storage::{IOFlushed, LogState, RaftLogReader, RaftLogStorage};
use openraft::type_config::alias::{EntryOf, LogIdOf, VoteOf};
use openraft::vote::RaftLeaderId;
use openraft::{Entry, EntryPayload, LogId, OptionalSend};
use rocksdb::{DB, Direction, IteratorMode, WriteBatch, WriteOptions};

use super::schema::{
    CF_RAFT_LOGS, CF_RAFT_METADATA, KEY_RAFT_COMMITTED, KEY_RAFT_LAST_PURGED, KEY_RAFT_VOTE, cf,
    decode_raft_log_key, raft_log_key,
};
use super::types::{RaftCommandData, SmRaftTypeConfig};

const LOG_ENTRY_BIN_VERSION: u8 = 0x01;
const LOG_ENTRY_HEADER_LEN: usize = 1 + 8 + 8 + 1;
const PAYLOAD_KIND_BLANK: u8 = 0;
const PAYLOAD_KIND_NORMAL: u8 = 1;
const PAYLOAD_KIND_MEMBERSHIP: u8 = 2;

/// Compact binary codec for `CF_RAFT_LOGS` entries:
/// `[version: u8 = 0x01][term: u64 LE][index: u64 LE][kind: u8][payload...]`
/// Avoids JSON + Base64 overhead on FlatBuffers `StampedCommand` payloads.
fn encode_log_entry(entry: &EntryOf<SmRaftTypeConfig>) -> io::Result<Vec<u8>> {
    let term: u64 = **entry.log_id.committed_leader_id();
    let index: u64 = entry.log_id.index();
    let mut out = match &entry.payload {
        EntryPayload::Blank => Vec::with_capacity(LOG_ENTRY_HEADER_LEN),
        EntryPayload::Normal(data) => Vec::with_capacity(LOG_ENTRY_HEADER_LEN + data.0.len()),
        EntryPayload::Membership(_) => Vec::with_capacity(LOG_ENTRY_HEADER_LEN + 128),
    };
    out.push(LOG_ENTRY_BIN_VERSION);
    out.extend_from_slice(&term.to_le_bytes());
    out.extend_from_slice(&index.to_le_bytes());
    match &entry.payload {
        EntryPayload::Blank => {
            out.push(PAYLOAD_KIND_BLANK);
        }
        EntryPayload::Normal(data) => {
            out.push(PAYLOAD_KIND_NORMAL);
            out.extend_from_slice(&data.0);
        }
        EntryPayload::Membership(m) => {
            out.push(PAYLOAD_KIND_MEMBERSHIP);
            serde_json::to_writer(&mut out, m)
                .map_err(|e| io::Error::new(io::ErrorKind::InvalidData, e))?;
        }
    }
    Ok(out)
}

/// Decode a `CF_RAFT_LOGS` entry from compact binary v1 or legacy JSON.
fn decode_log_entry(raw: &[u8]) -> io::Result<EntryOf<SmRaftTypeConfig>> {
    if raw.first() == Some(&b'{') {
        return serde_json::from_slice(raw)
            .map_err(|e| io::Error::new(io::ErrorKind::InvalidData, e));
    }
    if raw.len() < LOG_ENTRY_HEADER_LEN || raw[0] != LOG_ENTRY_BIN_VERSION {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            format!("invalid raft_logs entry header (len={})", raw.len()),
        ));
    }
    let term = u64::from_le_bytes(raw[1..9].try_into().unwrap());
    let index = u64::from_le_bytes(raw[9..17].try_into().unwrap());
    let kind = raw[17];
    let body = &raw[LOG_ENTRY_HEADER_LEN..];
    let payload = match kind {
        PAYLOAD_KIND_BLANK => EntryPayload::Blank,
        PAYLOAD_KIND_NORMAL => EntryPayload::Normal(RaftCommandData(body.to_vec())),
        PAYLOAD_KIND_MEMBERSHIP => {
            let m = serde_json::from_slice(body)
                .map_err(|e| io::Error::new(io::ErrorKind::InvalidData, e))?;
            EntryPayload::Membership(m)
        }
        other => {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                format!("unknown raft_logs payload kind {other}"),
            ));
        }
    };
    Ok(Entry {
        log_id: LogId::new(
            openraft::impls::leader_id_std::LeaderId::<u64, u64>::new(term, 0).to_committed(),
            index,
        ),
        payload,
    })
}

/// RocksDB-backed OpenRaft log storage (`raft_metadata` + `raft_logs` CFs).
#[derive(Clone)]
pub struct RocksLogStore {
    db: Arc<DB>,
}

impl RocksLogStore {
    pub fn new(db: Arc<DB>) -> Self {
        Self { db }
    }

    fn sync_write_opts() -> WriteOptions {
        let mut opts = WriteOptions::default();
        opts.set_sync(true);
        opts
    }

    fn nosync_write_opts() -> WriteOptions {
        let mut opts = WriteOptions::default();
        opts.set_sync(false);
        opts
    }

    fn read_json_meta<T: serde::de::DeserializeOwned>(&self, key: &[u8]) -> io::Result<Option<T>> {
        let raw = self
            .db
            .get_cf(cf(&self.db, CF_RAFT_METADATA), key)
            .map_err(|e| io::Error::other(format!("read raft_metadata: {e}")))?;
        match raw {
            Some(bytes) => serde_json::from_slice(&bytes)
                .map(Some)
                .map_err(|e| io::Error::new(io::ErrorKind::InvalidData, e)),
            None => Ok(None),
        }
    }

    fn write_json_meta<T: serde::Serialize>(
        &self,
        key: &[u8],
        val: &T,
        opts: &WriteOptions,
    ) -> io::Result<()> {
        let bytes =
            serde_json::to_vec(val).map_err(|e| io::Error::new(io::ErrorKind::InvalidData, e))?;
        self.db
            .put_cf_opt(cf(&self.db, CF_RAFT_METADATA), key, bytes, opts)
            .map_err(|e| io::Error::other(format!("write raft_metadata: {e}")))
    }

    fn delete_meta(&self, key: &[u8], opts: &WriteOptions) -> io::Result<()> {
        self.db
            .delete_cf_opt(cf(&self.db, CF_RAFT_METADATA), key, opts)
            .map_err(|e| io::Error::other(format!("delete raft_metadata: {e}")))
    }

    fn get_last_purged(&self) -> io::Result<Option<LogIdOf<SmRaftTypeConfig>>> {
        self.read_json_meta(KEY_RAFT_LAST_PURGED)
    }
}

impl RaftLogReader<SmRaftTypeConfig> for RocksLogStore {
    async fn try_get_log_entries<RB: RangeBounds<u64> + Clone + Debug + OptionalSend>(
        &mut self,
        range: RB,
    ) -> Result<Vec<EntryOf<SmRaftTypeConfig>>, io::Error> {
        let start = match range.start_bound() {
            Bound::Included(&s) => s,
            Bound::Excluded(&s) => match s.checked_add(1) {
                Some(v) => v,
                None => return Ok(Vec::new()),
            },
            Bound::Unbounded => 0,
        };
        let end_inclusive = match range.end_bound() {
            Bound::Included(&e) => e,
            Bound::Excluded(&e) => match e.checked_sub(1) {
                Some(v) => v,
                None => return Ok(Vec::new()),
            },
            Bound::Unbounded => u64::MAX,
        };
        if start > end_inclusive {
            return Ok(Vec::new());
        }

        let db = Arc::clone(&self.db);
        tokio::task::spawn_blocking(move || {
            let logs_cf = cf(&db, CF_RAFT_LOGS);
            let start_key = raft_log_key(start);
            let mut out = Vec::new();
            let iter = db.iterator_cf(logs_cf, IteratorMode::From(&start_key, Direction::Forward));
            for item in iter {
                let (k, v) =
                    item.map_err(|e| io::Error::other(format!("iterate raft_logs: {e}")))?;
                let Some(idx) = decode_raft_log_key(&k) else {
                    return Err(io::Error::new(
                        io::ErrorKind::InvalidData,
                        format!("invalid raft_logs key len {}", k.len()),
                    ));
                };
                if idx > end_inclusive {
                    break;
                }
                let entry = decode_log_entry(&v)?;
                out.push(entry);
            }
            Ok(out)
        })
        .await
        .map_err(|e| io::Error::other(format!("spawn_blocking try_get_log_entries: {e}")))?
    }

    async fn read_vote(&mut self) -> Result<Option<VoteOf<SmRaftTypeConfig>>, io::Error> {
        let this = self.clone();
        tokio::task::spawn_blocking(move || this.read_json_meta(KEY_RAFT_VOTE))
            .await
            .map_err(|e| io::Error::other(format!("spawn_blocking read_vote: {e}")))?
    }
}

impl RaftLogStorage<SmRaftTypeConfig> for RocksLogStore {
    type LogReader = Self;

    async fn get_log_state(&mut self) -> Result<LogState<SmRaftTypeConfig>, io::Error> {
        let this = self.clone();
        tokio::task::spawn_blocking(move || {
            let last_purged_log_id = this.get_last_purged()?;
            let logs_cf = cf(&this.db, CF_RAFT_LOGS);
            let mut iter = this.db.iterator_cf(logs_cf, IteratorMode::End);
            let last_entry_log_id = match iter.next() {
                Some(Ok((_k, v))) => {
                    let entry = decode_log_entry(&v)?;
                    Some(entry.log_id())
                }
                Some(Err(e)) => {
                    return Err(io::Error::other(format!("read last raft_logs entry: {e}")));
                }
                None => None,
            };
            let last_log_id = match (last_entry_log_id, last_purged_log_id) {
                (Some(last), _) => Some(last),
                (None, purged) => purged,
            };
            Ok(LogState {
                last_purged_log_id,
                last_log_id,
            })
        })
        .await
        .map_err(|e| io::Error::other(format!("spawn_blocking get_log_state: {e}")))?
    }

    async fn get_log_reader(&mut self) -> Self::LogReader {
        self.clone()
    }

    async fn save_vote(&mut self, vote: &VoteOf<SmRaftTypeConfig>) -> Result<(), io::Error> {
        let this = self.clone();
        let vote = *vote;
        tokio::task::spawn_blocking(move || {
            this.write_json_meta(KEY_RAFT_VOTE, &vote, &Self::sync_write_opts())
        })
        .await
        .map_err(|e| io::Error::other(format!("spawn_blocking save_vote: {e}")))?
    }

    async fn save_committed(
        &mut self,
        committed: Option<LogIdOf<SmRaftTypeConfig>>,
    ) -> Result<(), io::Error> {
        let this = self.clone();
        // `save_committed` runs synchronously inside OpenRaft's `RaftCore` loop.
        // Persist without an extra WAL fsync: `CF_RAFT_LOGS` is already synced in
        // `append()`, and on restart OpenRaft recovers committed state via leader
        // commit / no-op entry replay.
        tokio::task::spawn_blocking(move || {
            let opts = Self::nosync_write_opts();
            match committed {
                Some(c) => this.write_json_meta(KEY_RAFT_COMMITTED, &c, &opts),
                None => this.delete_meta(KEY_RAFT_COMMITTED, &opts),
            }
        })
        .await
        .map_err(|e| io::Error::other(format!("spawn_blocking save_committed: {e}")))?
    }

    async fn read_committed(&mut self) -> Result<Option<LogIdOf<SmRaftTypeConfig>>, io::Error> {
        let this = self.clone();
        tokio::task::spawn_blocking(move || this.read_json_meta(KEY_RAFT_COMMITTED))
            .await
            .map_err(|e| io::Error::other(format!("spawn_blocking read_committed: {e}")))?
    }

    async fn append<I>(
        &mut self,
        entries: I,
        callback: IOFlushed<SmRaftTypeConfig>,
    ) -> Result<(), io::Error>
    where
        I: IntoIterator<Item = EntryOf<SmRaftTypeConfig>> + OptionalSend,
        I::IntoIter: OptionalSend,
    {
        let entries_vec: Vec<EntryOf<SmRaftTypeConfig>> = entries.into_iter().collect();
        let db = Arc::clone(&self.db);
        let write_res = tokio::task::spawn_blocking(move || {
            let logs_cf = cf(&db, CF_RAFT_LOGS);
            let mut batch = WriteBatch::default();
            for entry in entries_vec {
                let key = raft_log_key(entry.index());
                let val = encode_log_entry(&entry)?;
                batch.put_cf(logs_cf, key, val);
            }
            db.write_opt(batch, &Self::sync_write_opts())
                .map_err(|e| io::Error::other(format!("append raft_logs: {e}")))
        })
        .await
        .map_err(|e| io::Error::other(format!("spawn_blocking append: {e}")))?;

        match write_res {
            Ok(()) => {
                callback.io_completed(Ok(()));
                Ok(())
            }
            Err(e) => {
                let err_msg = e.to_string();
                callback.io_completed(Err(io::Error::other(err_msg)));
                Err(e)
            }
        }
    }

    async fn truncate_after(
        &mut self,
        last_log_id: Option<LogIdOf<SmRaftTypeConfig>>,
    ) -> Result<(), io::Error> {
        let start_delete = match last_log_id {
            Some(id) => match id.index().checked_add(1) {
                Some(v) => v,
                None => return Ok(()),
            },
            None => 0,
        };
        let db = Arc::clone(&self.db);
        tokio::task::spawn_blocking(move || {
            let logs_cf = cf(&db, CF_RAFT_LOGS);
            let start_key = raft_log_key(start_delete);
            let mut batch = WriteBatch::default();
            let iter = db.iterator_cf(logs_cf, IteratorMode::From(&start_key, Direction::Forward));
            for item in iter {
                let (k, _) =
                    item.map_err(|e| io::Error::other(format!("iterate truncate_after: {e}")))?;
                batch.delete_cf(logs_cf, k);
            }
            db.write_opt(batch, &Self::sync_write_opts())
                .map_err(|e| io::Error::other(format!("write truncate_after: {e}")))
        })
        .await
        .map_err(|e| io::Error::other(format!("spawn_blocking truncate_after: {e}")))?
    }

    async fn purge(&mut self, log_id: LogIdOf<SmRaftTypeConfig>) -> Result<(), io::Error> {
        let db = Arc::clone(&self.db);
        tokio::task::spawn_blocking(move || {
            let meta_cf = cf(&db, CF_RAFT_METADATA);
            let logs_cf = cf(&db, CF_RAFT_LOGS);
            let purged_bytes = serde_json::to_vec(&log_id)
                .map_err(|e| io::Error::new(io::ErrorKind::InvalidData, e))?;
            let mut batch = WriteBatch::default();
            batch.put_cf(meta_cf, KEY_RAFT_LAST_PURGED, purged_bytes);

            let iter = db.iterator_cf(logs_cf, IteratorMode::Start);
            for item in iter {
                let (k, _) = item.map_err(|e| io::Error::other(format!("iterate purge: {e}")))?;
                let Some(idx) = decode_raft_log_key(&k) else {
                    continue;
                };
                if idx > log_id.index() {
                    break;
                }
                batch.delete_cf(logs_cf, k);
            }

            db.write_opt(batch, &Self::sync_write_opts())
                .map_err(|e| io::Error::other(format!("write purge: {e}")))
        })
        .await
        .map_err(|e| io::Error::other(format!("spawn_blocking purge: {e}")))?
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use openraft::StorageError;
    use openraft::testing::log::{StoreBuilder, Suite};
    use openraft::type_config::TypeConfigExt;
    use parking_lot::RwLock;
    use tempfile::TempDir;

    use super::RocksLogStore;
    use crate::metadata::raft::schema::open_rocksdb;
    use crate::metadata::raft::state_machine::RocksStateMachine;
    use crate::metadata::raft::types::SmRaftTypeConfig;

    struct RocksStoreBuilder;

    impl StoreBuilder<SmRaftTypeConfig, RocksLogStore, RocksStateMachine, TempDir>
        for RocksStoreBuilder
    {
        async fn build(
            &self,
        ) -> Result<(TempDir, RocksLogStore, RocksStateMachine), StorageError<SmRaftTypeConfig>>
        {
            let dir = TempDir::new().expect("create tempdir");
            let db = open_rocksdb(dir.path()).expect("open rocksdb");
            let snap_dir = dir.path().join("snapshots");
            let lock = Arc::new(RwLock::new(()));
            let log_store = RocksLogStore::new(Arc::clone(&db));
            let sm = RocksStateMachine::new(db, snap_dir, lock).expect("init state machine");
            Ok((dir, log_store, sm))
        }
    }

    #[test]
    fn openraft_official_storage_suite_passes() {
        SmRaftTypeConfig::run(async {
            Suite::test_all(RocksStoreBuilder {})
                .await
                .expect("OpenRaft official storage suite must pass");
        });
    }

    #[test]
    fn binary_log_entry_codec_round_trips_and_decodes_legacy_json() {
        use std::collections::{BTreeMap, BTreeSet};

        use openraft::type_config::alias::EntryOf;
        use openraft::vote::RaftLeaderId;
        use openraft::{EntryPayload, LogId, Membership};

        use super::{decode_log_entry, encode_log_entry};
        use crate::metadata::raft::types::{RaftCommandData, SmPeerNode};

        let lid = |term| {
            openraft::impls::leader_id_std::LeaderId::<u64, u64>::new(term, 0).to_committed()
        };

        let blank = EntryOf::<SmRaftTypeConfig> {
            log_id: LogId::new(lid(3), 10),
            payload: EntryPayload::Blank,
        };
        let encoded_blank = encode_log_entry(&blank).expect("encode blank");
        assert_eq!(
            decode_log_entry(&encoded_blank).expect("decode blank"),
            blank
        );

        let normal = EntryOf::<SmRaftTypeConfig> {
            log_id: LogId::new(lid(4), 11),
            payload: EntryPayload::Normal(RaftCommandData(vec![0, 1, 2, 0xFF, 0x7B, 42])),
        };
        let encoded_normal = encode_log_entry(&normal).expect("encode normal");
        assert_eq!(encoded_normal.len(), 18 + 6);
        assert_eq!(
            decode_log_entry(&encoded_normal).expect("decode normal"),
            normal
        );

        let mut nodes = BTreeMap::new();
        nodes.insert(
            1u64,
            SmPeerNode {
                raft_addr: "127.0.0.1:9802".to_string(),
                rpc_addr: "127.0.0.1:9800".to_string(),
            },
        );
        let membership = EntryOf::<SmRaftTypeConfig> {
            log_id: LogId::new(lid(5), 12),
            payload: EntryPayload::Membership(
                Membership::new(vec![BTreeSet::from([1u64])], nodes).expect("membership"),
            ),
        };
        let encoded_mem = encode_log_entry(&membership).expect("encode membership");
        assert_eq!(
            decode_log_entry(&encoded_mem).expect("decode membership"),
            membership
        );

        // Legacy JSON-encoded entry decodes seamlessly.
        let legacy_json = serde_json::to_vec(&normal).expect("legacy json");
        assert_eq!(
            decode_log_entry(&legacy_json).expect("decode legacy json"),
            normal
        );
    }
}
