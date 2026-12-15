use std::fs::{self, File};
use std::io::{self, BufReader, BufWriter, Read, Seek, SeekFrom, Write};
use std::path::{Path, PathBuf};
use std::sync::Arc;

use futures_util::{Stream, TryStreamExt};
use openraft::entry::RaftEntry;
use openraft::storage::{EntryResponder, RaftSnapshotBuilder, RaftStateMachine};
use openraft::type_config::alias::{LogIdOf, SnapshotMetaOf, SnapshotOf, StoredMembershipOf};
use openraft::{EntryPayload, OptionalSend, Snapshot, SnapshotMeta, StoredMembership};
use parking_lot::RwLock;
use rocksdb::{DB, IteratorMode, WriteBatch, WriteOptions};

use super::apply::apply_stamped_command;
use super::schema::{
    CF_RAFT_METADATA, CF_SM_METADATA, KEY_SM_INSTALLING_SNAPSHOT, KEY_SM_LAST_APPLIED,
    KEY_SM_LAST_MEMBERSHIP, SM_DATA_CFS, cf,
};
use super::types::{RaftResponse, SmRaftTypeConfig};

const SNAPSHOT_MAGIC: &[u8; 8] = b"LSSNAP01";
const SNAPSHOT_EOF_CF: u8 = 0xFF;
const CURRENT_POINTER_FILE: &str = "CURRENT";

/// RocksDB-backed OpenRaft state machine (`sm_metadata` + domain/index CFs).
#[derive(Clone)]
pub struct RocksStateMachine {
    db: Arc<DB>,
    snapshot_dir: PathBuf,
    snapshot_lock: Arc<RwLock<()>>,
}

impl RocksStateMachine {
    pub fn new(
        db: Arc<DB>,
        snapshot_dir: PathBuf,
        snapshot_lock: Arc<RwLock<()>>,
    ) -> io::Result<Self> {
        fs::create_dir_all(&snapshot_dir)?;
        // If a previous process crashed mid-`install_snapshot`, replay the
        // persisted verified snapshot idempotently before OpenRaft reads
        // `applied_state()` so RocksDB is never left half-wiped.
        if let Some(marker) = db
            .get_cf(cf(&db, CF_RAFT_METADATA), KEY_SM_INSTALLING_SNAPSHOT)
            .map_err(|e| io::Error::other(format!("read installing_snapshot marker: {e}")))?
        {
            let marker_name = String::from_utf8_lossy(&marker).trim().to_string();
            let snap_path = if !marker_name.is_empty() && snapshot_dir.join(&marker_name).exists() {
                snapshot_dir.join(&marker_name)
            } else {
                let current_name = fs::read_to_string(snapshot_dir.join(CURRENT_POINTER_FILE))?
                    .trim()
                    .to_string();
                snapshot_dir.join(current_name)
            };
            log::warn!(
                "recovering interrupted Raft install_snapshot from {}",
                snap_path.display()
            );
            Self::apply_snapshot_file_to_db(&db, &snap_path, None, &snapshot_lock)?;
        }
        Ok(Self {
            db,
            snapshot_dir,
            snapshot_lock,
        })
    }

    pub fn snapshot_dir(&self) -> &Path {
        &self.snapshot_dir
    }

    fn sync_write_opts() -> WriteOptions {
        let mut opts = WriteOptions::default();
        opts.set_sync(true);
        opts
    }

    fn prune_old_snapshots(snapshot_dir: &Path, keep_filename: &str) {
        let Ok(entries) = fs::read_dir(snapshot_dir) else {
            return;
        };
        for entry in entries.flatten() {
            let name = entry.file_name();
            let Some(name_str) = name.to_str() else {
                continue;
            };
            if name_str != keep_filename
                && name_str.starts_with("snap-")
                && name_str.ends_with(".snap")
            {
                let _ = fs::remove_file(entry.path());
            }
        }
    }

    /// Idempotently replace all `SM_DATA_CFS` with the contents of a verified
    /// snapshot file on disk, bracketed by a synced `KEY_SM_INSTALLING_SNAPSHOT`
    /// marker in `CF_RAFT_METADATA` so crashes mid-install recover cleanly on boot.
    fn apply_snapshot_file_to_db(
        db: &DB,
        snapshot_path: &Path,
        expected_meta: Option<&SnapshotMetaOf<SmRaftTypeConfig>>,
        snapshot_lock: &RwLock<()>,
    ) -> io::Result<()> {
        let (file_meta, payload_offset) = Self::read_snapshot_header_and_verify(snapshot_path)?;
        if let Some(expected) = expected_meta
            && &file_meta != expected
        {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "snapshot metadata mismatch",
            ));
        }

        let total_len = fs::metadata(snapshot_path)?.len();
        let compressed_len = total_len
            .checked_sub(payload_offset + 4)
            .ok_or_else(|| io::Error::new(io::ErrorKind::InvalidData, "truncated snapshot"))?;

        let snap_name = snapshot_path
            .file_name()
            .and_then(|s| s.to_str())
            .unwrap_or("");
        let raft_meta_cf = cf(db, CF_RAFT_METADATA);
        db.put_cf_opt(
            raft_meta_cf,
            KEY_SM_INSTALLING_SNAPSHOT,
            snap_name.as_bytes(),
            &Self::sync_write_opts(),
        )
        .map_err(|e| io::Error::other(format!("write installing_snapshot marker: {e}")))?;

        // Hold exclusive snapshot_lock while replacing all SM CFs so readers never
        // see half-installed state.
        let _write_guard = snapshot_lock.write();
        let mut no_sync = WriteOptions::default();
        no_sync.set_sync(false);

        // Clear every SM CF before loading snapshot records.
        for cf_name in SM_DATA_CFS {
            let handle = cf(db, cf_name);
            let mut wb = WriteBatch::default();
            let mut count = 0usize;
            for item in db.iterator_cf(handle, IteratorMode::Start) {
                let (k, _) =
                    item.map_err(|e| io::Error::other(format!("clear cf {cf_name}: {e}")))?;
                wb.delete_cf(handle, k);
                count += 1;
                if count >= 4096 {
                    db.write_opt(wb, &no_sync)
                        .map_err(|e| io::Error::other(format!("write clear {cf_name}: {e}")))?;
                    wb = WriteBatch::default();
                    count = 0;
                }
            }
            if count > 0 {
                db.write_opt(wb, &no_sync)
                    .map_err(|e| io::Error::other(format!("write clear {cf_name}: {e}")))?;
            }
        }

        // Stream decompressed entries into RocksDB in bounded batches.
        let mut f = File::open(snapshot_path)?;
        f.seek(SeekFrom::Start(payload_offset))?;
        let limited = BufReader::with_capacity(64 * 1024, f.take(compressed_len));
        let mut decoder = zstd::Decoder::new(limited)
            .map_err(|e| io::Error::other(format!("init zstd decoder: {e}")))?;

        let mut wb = WriteBatch::default();
        let mut batch_count = 0usize;
        let mut tag = [0u8; 1];
        loop {
            decoder.read_exact(&mut tag)?;
            if tag[0] == SNAPSHOT_EOF_CF {
                break;
            }
            let cf_idx = tag[0] as usize;
            let cf_name = SM_DATA_CFS.get(cf_idx).ok_or_else(|| {
                io::Error::new(
                    io::ErrorKind::InvalidData,
                    format!("unknown cf_idx {cf_idx} in snapshot"),
                )
            })?;
            let mut len_buf = [0u8; 4];
            decoder.read_exact(&mut len_buf)?;
            let klen = u32::from_be_bytes(len_buf) as usize;
            let mut key = vec![0u8; klen];
            decoder.read_exact(&mut key)?;

            decoder.read_exact(&mut len_buf)?;
            let vlen = u32::from_be_bytes(len_buf) as usize;
            let mut val = vec![0u8; vlen];
            decoder.read_exact(&mut val)?;

            wb.put_cf(cf(db, cf_name), key, val);
            batch_count += 1;
            if batch_count >= 4096 {
                db.write_opt(wb, &no_sync)
                    .map_err(|e| io::Error::other(format!("install batch: {e}")))?;
                wb = WriteBatch::default();
                batch_count = 0;
            }
        }

        // Ensure last_applied and last_membership match meta authoritatively.
        let sm_cf = cf(db, CF_SM_METADATA);
        match file_meta.last_log_id {
            Some(log_id) => {
                let bytes = serde_json::to_vec(&log_id)
                    .map_err(|e| io::Error::new(io::ErrorKind::InvalidData, e))?;
                wb.put_cf(sm_cf, KEY_SM_LAST_APPLIED, bytes);
            }
            None => wb.delete_cf(sm_cf, KEY_SM_LAST_APPLIED),
        }
        let mem_bytes = serde_json::to_vec(&file_meta.last_membership)
            .map_err(|e| io::Error::new(io::ErrorKind::InvalidData, e))?;
        wb.put_cf(sm_cf, KEY_SM_LAST_MEMBERSHIP, mem_bytes);

        db.write_opt(wb, &no_sync)
            .map_err(|e| io::Error::other(format!("install final batch: {e}")))?;
        db.flush_wal(true)
            .map_err(|e| io::Error::other(format!("flush_wal install_snapshot: {e}")))?;

        db.delete_cf_opt(
            raft_meta_cf,
            KEY_SM_INSTALLING_SNAPSHOT,
            &Self::sync_write_opts(),
        )
        .map_err(|e| io::Error::other(format!("clear installing_snapshot marker: {e}")))?;
        Ok(())
    }

    fn read_applied_and_membership(
        db: &DB,
    ) -> io::Result<(
        Option<LogIdOf<SmRaftTypeConfig>>,
        StoredMembershipOf<SmRaftTypeConfig>,
    )> {
        let sm_cf = cf(db, CF_SM_METADATA);
        let last_applied = match db
            .get_cf(sm_cf, KEY_SM_LAST_APPLIED)
            .map_err(|e| io::Error::other(format!("read last_applied: {e}")))?
        {
            Some(bytes) => Some(
                serde_json::from_slice(&bytes)
                    .map_err(|e| io::Error::new(io::ErrorKind::InvalidData, e))?,
            ),
            None => None,
        };
        let last_membership = match db
            .get_cf(sm_cf, KEY_SM_LAST_MEMBERSHIP)
            .map_err(|e| io::Error::other(format!("read last_membership: {e}")))?
        {
            Some(bytes) => serde_json::from_slice(&bytes)
                .map_err(|e| io::Error::new(io::ErrorKind::InvalidData, e))?,
            None => StoredMembership::default(),
        };
        Ok((last_applied, last_membership))
    }

    fn write_current_pointer(snapshot_dir: &Path, filename: &str) -> io::Result<()> {
        let tmp = snapshot_dir.join(format!("{CURRENT_POINTER_FILE}.tmp"));
        let dst = snapshot_dir.join(CURRENT_POINTER_FILE);
        {
            let mut f = File::create(&tmp)?;
            f.write_all(filename.as_bytes())?;
            f.sync_all()?;
        }
        fs::rename(&tmp, &dst)?;
        Ok(())
    }

    fn read_snapshot_header_and_verify(
        path: &Path,
    ) -> io::Result<(SnapshotMetaOf<SmRaftTypeConfig>, u64)> {
        let mut f = File::open(path)?;
        let total_len = f.metadata()?.len();
        if total_len < (SNAPSHOT_MAGIC.len() + 4 + 4) as u64 {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "snapshot file too short",
            ));
        }
        let body_len = total_len - 4;
        let mut hasher = crc32fast::Hasher::new();
        let mut remaining = body_len;
        let mut buf = [0u8; 64 * 1024];
        while remaining > 0 {
            let to_read = (remaining as usize).min(buf.len());
            f.read_exact(&mut buf[..to_read])?;
            hasher.update(&buf[..to_read]);
            remaining -= to_read as u64;
        }
        let mut crc_bytes = [0u8; 4];
        f.read_exact(&mut crc_bytes)?;
        let expected_crc = u32::from_be_bytes(crc_bytes);
        let actual_crc = hasher.finalize();
        if expected_crc != actual_crc {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                format!("snapshot crc32 mismatch: expected {expected_crc:#x}, got {actual_crc:#x}"),
            ));
        }

        f.seek(SeekFrom::Start(0))?;
        let mut magic = [0u8; 8];
        f.read_exact(&mut magic)?;
        if &magic != SNAPSHOT_MAGIC {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "invalid snapshot magic",
            ));
        }
        let mut meta_len_bytes = [0u8; 4];
        f.read_exact(&mut meta_len_bytes)?;
        let meta_len = u32::from_be_bytes(meta_len_bytes) as usize;
        let mut meta_bytes = vec![0u8; meta_len];
        f.read_exact(&mut meta_bytes)?;
        let meta: SnapshotMetaOf<SmRaftTypeConfig> = serde_json::from_slice(&meta_bytes)
            .map_err(|e| io::Error::new(io::ErrorKind::InvalidData, e))?;
        let payload_offset = 8 + 4 + meta_len as u64;
        Ok((meta, payload_offset))
    }
}

/// Wrapper around `BufWriter<File>` that updates a `crc32fast::Hasher` on every write.
struct HashingWriter<W: Write> {
    inner: W,
    hasher: crc32fast::Hasher,
}

impl<W: Write> HashingWriter<W> {
    fn new(inner: W) -> Self {
        Self {
            inner,
            hasher: crc32fast::Hasher::new(),
        }
    }

    fn finish(mut self) -> io::Result<(W, u32)> {
        self.inner.flush()?;
        Ok((self.inner, self.hasher.finalize()))
    }
}

impl<W: Write> Write for HashingWriter<W> {
    fn write(&mut self, buf: &[u8]) -> io::Result<usize> {
        let n = self.inner.write(buf)?;
        self.hasher.update(&buf[..n]);
        Ok(n)
    }

    fn flush(&mut self) -> io::Result<()> {
        self.inner.flush()
    }
}

impl RaftSnapshotBuilder<SmRaftTypeConfig> for RocksStateMachine {
    type SnapshotData = tokio::fs::File;

    async fn build_snapshot(
        &mut self,
    ) -> Result<SnapshotOf<SmRaftTypeConfig, Self::SnapshotData>, io::Error> {
        let db = Arc::clone(&self.db);
        let snapshot_dir = self.snapshot_dir.clone();
        let snapshot_lock = Arc::clone(&self.snapshot_lock);

        let (meta, final_path) = tokio::task::spawn_blocking(move || -> io::Result<_> {
            let _read_guard = snapshot_lock.read();
            let snap = db.snapshot();
            let sm_cf = cf(&db, CF_SM_METADATA);
            let last_applied: Option<LogIdOf<SmRaftTypeConfig>> = match snap
                .get_cf(sm_cf, KEY_SM_LAST_APPLIED)
                .map_err(|e| io::Error::other(format!("snap read last_applied: {e}")))?
            {
                Some(b) => Some(
                    serde_json::from_slice(&b)
                        .map_err(|e| io::Error::new(io::ErrorKind::InvalidData, e))?,
                ),
                None => None,
            };
            let last_membership: StoredMembershipOf<SmRaftTypeConfig> = match snap
                .get_cf(sm_cf, KEY_SM_LAST_MEMBERSHIP)
                .map_err(|e| io::Error::other(format!("snap read last_membership: {e}")))?
            {
                Some(b) => serde_json::from_slice(&b)
                    .map_err(|e| io::Error::new(io::ErrorKind::InvalidData, e))?,
                None => StoredMembership::default(),
            };
            drop(_read_guard);

            let meta = SnapshotMeta {
                last_log_id: last_applied,
                last_membership,
            };
            let meta_json = serde_json::to_vec(&meta)
                .map_err(|e| io::Error::new(io::ErrorKind::InvalidData, e))?;

            let idx = last_applied.map_or(0, |id| id.index());
            let nonce = std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap_or_default()
                .as_nanos();
            let filename = format!("snap-{idx}-{nonce}.snap");
            let tmp_path = snapshot_dir.join(format!("{filename}.tmp"));
            let final_path = snapshot_dir.join(&filename);

            let file = File::create(&tmp_path)?;
            let mut hw = HashingWriter::new(BufWriter::with_capacity(64 * 1024, file));
            hw.write_all(SNAPSHOT_MAGIC)?;
            hw.write_all(&(meta_json.len() as u32).to_be_bytes())?;
            hw.write_all(&meta_json)?;

            let mut encoder = zstd::Encoder::new(hw, 1)
                .map_err(|e| io::Error::other(format!("init zstd encoder: {e}")))?;

            for (cf_idx, cf_name) in SM_DATA_CFS.iter().enumerate() {
                let handle = cf(&db, cf_name);
                let iter = snap.iterator_cf(handle, IteratorMode::Start);
                for item in iter {
                    let (k, v) =
                        item.map_err(|e| io::Error::other(format!("snap iterate {cf_name}: {e}")))?;
                    encoder.write_all(&[cf_idx as u8])?;
                    encoder.write_all(&(k.len() as u32).to_be_bytes())?;
                    encoder.write_all(&k)?;
                    encoder.write_all(&(v.len() as u32).to_be_bytes())?;
                    encoder.write_all(&v)?;
                }
            }
            encoder.write_all(&[SNAPSHOT_EOF_CF])?;
            let hw = encoder
                .finish()
                .map_err(|e| io::Error::other(format!("finish zstd encoder: {e}")))?;
            let (mut bw, crc) = hw.finish()?;
            bw.write_all(&crc.to_be_bytes())?;
            bw.flush()?;
            bw.into_inner()
                .map_err(|e| io::Error::other(e.to_string()))?
                .sync_all()?;

            fs::rename(&tmp_path, &final_path)?;
            Self::write_current_pointer(&snapshot_dir, &filename)?;
            Self::prune_old_snapshots(&snapshot_dir, &filename);
            Ok((meta, final_path))
        })
        .await
        .map_err(|e| io::Error::other(format!("spawn_blocking build_snapshot: {e}")))??;

        let file = tokio::fs::File::open(&final_path).await?;
        Ok(Snapshot {
            meta,
            snapshot: file,
        })
    }
}

impl RaftStateMachine<SmRaftTypeConfig> for RocksStateMachine {
    type SnapshotData = tokio::fs::File;
    type SnapshotBuilder = Self;

    async fn applied_state(
        &mut self,
    ) -> Result<
        (
            Option<LogIdOf<SmRaftTypeConfig>>,
            StoredMembershipOf<SmRaftTypeConfig>,
        ),
        io::Error,
    > {
        let db = Arc::clone(&self.db);
        tokio::task::spawn_blocking(move || Self::read_applied_and_membership(&db))
            .await
            .map_err(|e| io::Error::other(format!("spawn_blocking applied_state: {e}")))?
    }

    async fn apply<Strm>(&mut self, mut entries: Strm) -> Result<(), io::Error>
    where
        Strm: Stream<Item = Result<EntryResponder<SmRaftTypeConfig>, io::Error>>
            + Unpin
            + OptionalSend,
    {
        let mut batch_items = Vec::new();
        while let Some(item) = entries.try_next().await? {
            batch_items.push(item);
        }
        if batch_items.is_empty() {
            return Ok(());
        }

        let db = Arc::clone(&self.db);
        let snapshot_lock = Arc::clone(&self.snapshot_lock);

        let responders_and_res = tokio::task::spawn_blocking(move || -> io::Result<_> {
            let _read_guard = snapshot_lock.read();
            let mut no_sync = WriteOptions::default();
            no_sync.set_sync(false);
            let sm_cf = cf(&db, CF_SM_METADATA);
            let mut completed = Vec::with_capacity(batch_items.len());

            for (entry, responder) in batch_items {
                let log_id = entry.log_id();
                let mut wb = WriteBatch::default();

                let response = match entry.payload {
                    EntryPayload::Blank => RaftResponse::Unit,
                    EntryPayload::Normal(cmd) => apply_stamped_command(&db, &mut wb, &cmd.0),
                    EntryPayload::Membership(m) => {
                        let stored = StoredMembership::new(Some(log_id), m);
                        let bytes = serde_json::to_vec(&stored)
                            .map_err(|e| io::Error::new(io::ErrorKind::InvalidData, e))?;
                        wb.put_cf(sm_cf, KEY_SM_LAST_MEMBERSHIP, bytes);
                        RaftResponse::Unit
                    }
                };

                let applied_bytes = serde_json::to_vec(&log_id)
                    .map_err(|e| io::Error::new(io::ErrorKind::InvalidData, e))?;
                wb.put_cf(sm_cf, KEY_SM_LAST_APPLIED, applied_bytes);

                db.write_opt(wb, &no_sync)
                    .map_err(|e| io::Error::other(format!("apply WriteBatch: {e}")))?;
                completed.push((responder, response));
            }

            db.flush_wal(true)
                .map_err(|e| io::Error::other(format!("flush_wal after apply batch: {e}")))?;
            Ok(completed)
        })
        .await
        .map_err(|e| io::Error::other(format!("spawn_blocking apply: {e}")))??;

        for (responder, response) in responders_and_res {
            if let Some(r) = responder {
                r.send(response);
            }
        }
        Ok(())
    }

    async fn get_snapshot_builder(&mut self) -> Self::SnapshotBuilder {
        self.clone()
    }

    async fn install_snapshot(
        &mut self,
        meta: &SnapshotMetaOf<SmRaftTypeConfig>,
        snapshot: Self::SnapshotData,
    ) -> Result<(), io::Error> {
        let db = Arc::clone(&self.db);
        let snapshot_dir = self.snapshot_dir.clone();
        let snapshot_lock = Arc::clone(&self.snapshot_lock);
        let expected_meta = meta.clone();
        let std_file = snapshot.into_std().await;

        tokio::task::spawn_blocking(move || -> io::Result<()> {
            // Copy incoming snapshot stream into a private verified file under snapshot_dir.
            let idx = expected_meta.last_log_id.map_or(0, |id| id.index());
            let nonce = std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap_or_default()
                .as_nanos();
            let filename = format!("snap-installed-{idx}-{nonce}.snap");
            let staged_path = snapshot_dir.join(format!("{filename}.tmp"));
            let final_path = snapshot_dir.join(&filename);

            {
                let mut src = std_file;
                src.seek(SeekFrom::Start(0))?;
                let mut dst = File::create(&staged_path)?;
                io::copy(&mut src, &mut dst)?;
                dst.sync_all()?;
            }

            let (file_meta, _) = match Self::read_snapshot_header_and_verify(&staged_path) {
                Ok(v) => v,
                Err(e) => {
                    let _ = fs::remove_file(&staged_path);
                    return Err(e);
                }
            };
            if file_meta != expected_meta {
                let _ = fs::remove_file(&staged_path);
                return Err(io::Error::new(
                    io::ErrorKind::InvalidData,
                    "snapshot metadata mismatch",
                ));
            }

            // Persist the verified snapshot file and CURRENT pointer BEFORE
            // modifying RocksDB CFs so a crash mid-install replays cleanly on reboot.
            fs::rename(&staged_path, &final_path)?;
            Self::write_current_pointer(&snapshot_dir, &filename)?;
            Self::apply_snapshot_file_to_db(
                &db,
                &final_path,
                Some(&expected_meta),
                &snapshot_lock,
            )?;
            Self::prune_old_snapshots(&snapshot_dir, &filename);
            Ok(())
        })
        .await
        .map_err(|e| io::Error::other(format!("spawn_blocking install_snapshot: {e}")))?
    }

    async fn get_current_snapshot(
        &mut self,
    ) -> Result<Option<SnapshotOf<SmRaftTypeConfig, Self::SnapshotData>>, io::Error> {
        let snapshot_dir = self.snapshot_dir.clone();
        let meta_and_path = tokio::task::spawn_blocking(move || -> io::Result<Option<_>> {
            let pointer_path = snapshot_dir.join(CURRENT_POINTER_FILE);
            if !pointer_path.exists() {
                return Ok(None);
            }
            let filename = fs::read_to_string(&pointer_path)?.trim().to_string();
            if filename.is_empty() {
                return Ok(None);
            }
            let path = snapshot_dir.join(&filename);
            if !path.exists() {
                return Ok(None);
            }
            let (meta, _) = Self::read_snapshot_header_and_verify(&path)?;
            Ok(Some((meta, path)))
        })
        .await
        .map_err(|e| io::Error::other(format!("spawn_blocking get_current_snapshot: {e}")))??;

        match meta_and_path {
            Some((meta, path)) => {
                let file = tokio::fs::File::open(&path).await?;
                Ok(Some(Snapshot {
                    meta,
                    snapshot: file,
                }))
            }
            None => Ok(None),
        }
    }
}

#[cfg(test)]
mod tests {
    use std::fs;
    use std::sync::Arc;

    use openraft::storage::{RaftSnapshotBuilder, RaftStateMachine};
    use openraft::vote::RaftLeaderId;
    use parking_lot::RwLock;
    use tempfile::TempDir;

    use super::*;
    use crate::metadata::raft::schema::{CF_STREAMS, open_rocksdb};

    #[tokio::test]
    async fn snapshot_prunes_old_files_and_recovers_interrupted_install() {
        let dir = TempDir::new().expect("tempdir");
        let db = open_rocksdb(dir.path()).expect("open rocksdb");
        let snap_dir = dir.path().join("snapshots");
        let lock = Arc::new(RwLock::new(()));

        // Seed dummy stream key + last_applied in RocksDB.
        let sample_key = 42u32.to_be_bytes();
        let sample_val = b"stream-42-payload";
        db.put_cf(cf(&db, CF_STREAMS), sample_key, sample_val)
            .unwrap();
        let log_id: LogIdOf<SmRaftTypeConfig> = openraft::LogId::new(
            openraft::impls::leader_id_std::LeaderId::<u64, u64>::new(1, 1).to_committed(),
            10,
        );
        db.put_cf(
            cf(&db, CF_SM_METADATA),
            KEY_SM_LAST_APPLIED,
            serde_json::to_vec(&log_id).unwrap(),
        )
        .unwrap();

        let mut sm = RocksStateMachine::new(Arc::clone(&db), snap_dir.clone(), Arc::clone(&lock))
            .expect("init sm");

        // Build 3 consecutive snapshots and verify older `.snap` files are pruned.
        for _ in 0..3 {
            let _snap = sm.build_snapshot().await.expect("build snapshot");
            tokio::time::sleep(std::time::Duration::from_millis(2)).await;
        }
        let snap_files: Vec<_> = fs::read_dir(&snap_dir)
            .unwrap()
            .flatten()
            .filter(|e| {
                e.file_name()
                    .to_str()
                    .is_some_and(|n| n.starts_with("snap-") && n.ends_with(".snap"))
            })
            .collect();
        assert_eq!(
            snap_files.len(),
            1,
            "superseded snapshot files must be pruned, found {}",
            snap_files.len()
        );
        let current_name = fs::read_to_string(snap_dir.join(CURRENT_POINTER_FILE))
            .unwrap()
            .trim()
            .to_string();

        // Simulate crash mid-install_snapshot: marker set, SM CFs half-wiped.
        db.put_cf(
            cf(&db, CF_RAFT_METADATA),
            KEY_SM_INSTALLING_SNAPSHOT,
            current_name.as_bytes(),
        )
        .unwrap();
        db.delete_cf(cf(&db, CF_STREAMS), sample_key).unwrap();
        db.delete_cf(cf(&db, CF_SM_METADATA), KEY_SM_LAST_APPLIED)
            .unwrap();

        // Reopening RocksStateMachine must replay the snapshot and restore state.
        let mut recovered =
            RocksStateMachine::new(Arc::clone(&db), snap_dir.clone(), Arc::clone(&lock))
                .expect("recover interrupted snapshot install");
        assert!(
            db.get_cf(cf(&db, CF_RAFT_METADATA), KEY_SM_INSTALLING_SNAPSHOT)
                .unwrap()
                .is_none(),
            "recovery marker must be cleared after replay"
        );
        assert_eq!(
            db.get_cf(cf(&db, CF_STREAMS), sample_key)
                .unwrap()
                .as_deref(),
            Some(&sample_val[..]),
            "CF_STREAMS must be restored from persisted snapshot"
        );
        let (applied, _) = recovered.applied_state().await.unwrap();
        assert_eq!(applied, Some(log_id));
    }
}
