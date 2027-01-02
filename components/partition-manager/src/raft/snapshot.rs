//! Streaming file-backed PM Raft snapshot format, chunked transfer receiver, and
//! crash-safe bounded-batch RocksDB installer.
//!
//! Never buffers a full broker namespace snapshot in RAM. Supports >8 MiB snapshots
//! via 512 KiB chunked RPCs and idempotent recovery on interrupted `install_snapshot`.

use std::collections::HashMap;
use std::fs::{self, File, OpenOptions};
use std::io::{self, BufReader, BufWriter, Read, Seek, SeekFrom, Write};
use std::path::{Path, PathBuf};
use std::sync::Mutex;

use aws_lc_rs::digest;
use openraft::type_config::alias::{LogIdOf, SnapshotMetaOf, StoredMembershipOf};
use rocksdb::{DB, Direction, IteratorMode, SnapshotWithThreadMode, WriteBatch, WriteOptions};
use serde::{Deserialize, Serialize};
use uuid::Uuid;

use super::C;
use crate::Catalog;
use crate::broker::keys::BROKER_PREFIX;

const SNAPSHOT_MAGIC: &[u8; 8] = b"LPMSNP01";
const SNAPSHOT_FORMAT_VERSION: u32 = 1;
const RECORD_EOF_SENTINEL: u32 = u32::MAX;
pub(crate) const CURRENT_POINTER_FILE: &str = "CURRENT";
pub(crate) const KEY_INSTALLING_SNAPSHOT: &[u8] = b"installing_snapshot";
pub(crate) const SNAPSHOT_CHUNK_BYTES: usize = 512 * 1024;
const INSTALL_BATCH_RECORDS: usize = 512;
const INSTALL_BATCH_BYTES: usize = 512 * 1024;

/// Lightweight handle to a verified immutable snapshot file on disk.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct SnapshotHandle {
    pub path: PathBuf,
    pub snapshot_id: String,
    pub byte_len: u64,
    pub sha256: [u8; 32],
}

/// Verified metadata manifest stored inside every snapshot file header.
#[derive(Clone, Debug, Serialize, Deserialize)]
pub(crate) struct SnapshotManifestHeader {
    pub cluster: String,
    pub snapshot_id: String,
    pub applied: Option<LogIdOf<C>>,
    pub membership: StoredMembershipOf<C>,
}

/// Verified metadata stored alongside `CURRENT` for `get_current_snapshot`.
#[derive(Clone, Debug, Serialize, Deserialize)]
pub(crate) struct PublishedSnapshotRecord {
    pub meta: SnapshotMetaOf<C>,
    pub filename: String,
    pub snapshot_id: String,
    pub byte_len: u64,
    pub sha256: [u8; 32],
}

struct HashingWriter<W> {
    inner: W,
    hasher: digest::Context,
    written: u64,
}

impl<W: Write> HashingWriter<W> {
    fn new(inner: W) -> Self {
        Self {
            inner,
            hasher: digest::Context::new(&digest::SHA256),
            written: 0,
        }
    }

    fn write_all_hashed(&mut self, buf: &[u8]) -> io::Result<()> {
        self.inner.write_all(buf)?;
        self.hasher.update(buf);
        self.written += buf.len() as u64;
        Ok(())
    }

    fn finish_and_write_footer(mut self) -> io::Result<(W, u64, [u8; 32])> {
        let body_bytes = self.written;
        let sha: [u8; 32] = self
            .hasher
            .finish()
            .as_ref()
            .try_into()
            .expect("SHA-256 is 32 bytes");
        self.inner.write_all(&body_bytes.to_be_bytes())?;
        self.inner.write_all(&sha)?;
        self.inner.flush()?;
        let total_len = body_bytes + 8 + 32;
        Ok((self.inner, total_len, sha))
    }
}

/// Stream a point-in-time RocksDB snapshot (`catalog` + sorted `B/` broker records) to a
/// temporary file, sync, and return `(tmp_path, total_bytes, sha256)`.
pub(crate) fn write_snapshot_file(
    snapshot_dir: &Path,
    header: &SnapshotManifestHeader,
    catalog: &Catalog,
    rocks_snap: &SnapshotWithThreadMode<'_, DB>,
) -> io::Result<(PathBuf, u64, [u8; 32])> {
    fs::create_dir_all(snapshot_dir)?;
    let tmp_path = snapshot_dir.join(format!("build-{}.tmp", Uuid::new_v4()));
    let file = File::create(&tmp_path)?;
    let mut w = HashingWriter::new(BufWriter::with_capacity(64 * 1024, file));

    w.write_all_hashed(SNAPSHOT_MAGIC)?;
    w.write_all_hashed(&SNAPSHOT_FORMAT_VERSION.to_be_bytes())?;

    let header_json = serde_json::to_vec(header).map_err(io::Error::other)?;
    w.write_all_hashed(&(header_json.len() as u32).to_be_bytes())?;
    w.write_all_hashed(&header_json)?;

    let catalog_json = serde_json::to_vec(catalog).map_err(io::Error::other)?;
    w.write_all_hashed(&(catalog_json.len() as u32).to_be_bytes())?;
    w.write_all_hashed(&catalog_json)?;

    for item in rocks_snap.iterator(IteratorMode::From(BROKER_PREFIX, Direction::Forward)) {
        let (k, v) = item.map_err(io::Error::other)?;
        if !k.starts_with(BROKER_PREFIX) {
            break;
        }
        w.write_all_hashed(&(k.len() as u32).to_be_bytes())?;
        w.write_all_hashed(&k)?;
        w.write_all_hashed(&(v.len() as u32).to_be_bytes())?;
        w.write_all_hashed(&v)?;
    }
    w.write_all_hashed(&RECORD_EOF_SENTINEL.to_be_bytes())?;

    let (buf_writer, total_len, sha) = w.finish_and_write_footer()?;
    let file = buf_writer.into_inner().map_err(io::Error::other)?;
    file.sync_all()?;
    Ok((tmp_path, total_len, sha))
}

/// Verify an on-disk snapshot file's magic, version, length, SHA-256 footer, and header.
pub(crate) fn verify_snapshot_file(
    path: &Path,
    expected_cluster: &str,
    expected_bytes: Option<u64>,
    expected_sha256: Option<[u8; 32]>,
) -> io::Result<(SnapshotManifestHeader, u64, [u8; 32])> {
    let mut file = File::open(path)?;
    let file_len = file.metadata()?.len();
    if file_len < 8 + 4 + 4 + 4 + 4 + 8 + 32 {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "snapshot file truncated",
        ));
    }
    if let Some(exp) = expected_bytes
        && exp != file_len
    {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            format!("snapshot length mismatch: expected {exp}, got {file_len}"),
        ));
    }

    // Read 40-byte footer first.
    let body_len = file_len - 40;
    file.seek(SeekFrom::Start(body_len))?;
    let mut footer = [0u8; 40];
    file.read_exact(&mut footer)?;
    let declared_body_len = u64::from_be_bytes(footer[0..8].try_into().unwrap());
    let declared_sha: [u8; 32] = footer[8..40].try_into().unwrap();
    if declared_body_len != body_len {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "snapshot footer body length mismatch",
        ));
    }
    if let Some(exp_sha) = expected_sha256
        && exp_sha != declared_sha
    {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "snapshot SHA-256 mismatch with manifest",
        ));
    }

    // Stream the entire body to verify SHA-256 without loading into RAM.
    file.seek(SeekFrom::Start(0))?;
    let mut reader = BufReader::with_capacity(64 * 1024, file);
    let mut hasher = digest::Context::new(&digest::SHA256);
    let mut remaining = body_len;
    let mut buf = [0u8; 64 * 1024];
    while remaining > 0 {
        let to_read = (remaining as usize).min(buf.len());
        reader.read_exact(&mut buf[..to_read])?;
        hasher.update(&buf[..to_read]);
        remaining -= to_read as u64;
    }
    let computed_sha: [u8; 32] = hasher
        .finish()
        .as_ref()
        .try_into()
        .expect("SHA-256 is 32 bytes");
    if computed_sha != declared_sha {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "snapshot SHA-256 verification failed",
        ));
    }

    // Rewind and parse header.
    let mut file = reader.into_inner();
    file.seek(SeekFrom::Start(0))?;
    let mut magic = [0u8; 8];
    file.read_exact(&mut magic)?;
    if &magic != SNAPSHOT_MAGIC {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "invalid PM snapshot magic",
        ));
    }
    let version = read_u32(&mut file)?;
    if version != SNAPSHOT_FORMAT_VERSION {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            format!("unsupported PM snapshot version {version}"),
        ));
    }
    let header_len = read_u32(&mut file)? as usize;
    if header_len > 1024 * 1024 {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "oversized snapshot header",
        ));
    }
    let mut header_buf = vec![0u8; header_len];
    file.read_exact(&mut header_buf)?;
    let header: SnapshotManifestHeader =
        serde_json::from_slice(&header_buf).map_err(io::Error::other)?;
    if header.cluster != expected_cluster {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "snapshot cluster mismatch",
        ));
    }
    Ok((header, file_len, computed_sha))
}

/// Apply a verified snapshot file into RocksDB in bounded batches, clearing stale `B/` keys
/// and atomically committing `KEY_CATALOG`, `KEY_APPLIED_META`, and clearing `KEY_INSTALLING_SNAPSHOT`.
#[allow(clippy::too_many_arguments)]
pub(crate) fn apply_verified_snapshot_to_db(
    db: &DB,
    path: &Path,
    expected_cluster: &str,
    applied_meta_key: &[u8],
    catalog_key: &[u8],
    legacy_state_key: &[u8],
    published_record_key: &[u8],
    published_record: Option<&PublishedSnapshotRecord>,
) -> io::Result<SnapshotManifestHeader> {
    let (header, _len, _sha) = verify_snapshot_file(path, expected_cluster, None, None)?;

    let mut sync_opts = WriteOptions::default();
    sync_opts.set_sync(true);
    let mut nosync_opts = WriteOptions::default();
    nosync_opts.set_sync(false);

    // 1. Delete existing B/ keys in bounded batches.
    loop {
        let mut del_batch = WriteBatch::default();
        let mut count = 0usize;
        for item in db.iterator(IteratorMode::From(BROKER_PREFIX, Direction::Forward)) {
            let (k, _) = item.map_err(io::Error::other)?;
            if !k.starts_with(BROKER_PREFIX) {
                break;
            }
            del_batch.delete(k);
            count += 1;
            if count >= INSTALL_BATCH_RECORDS {
                break;
            }
        }
        if count == 0 {
            break;
        }
        db.write_opt(del_batch, &nosync_opts)
            .map_err(io::Error::other)?;
    }

    // 2. Open verified snapshot file, read catalog, and stream B/ records in bounded batches.
    let mut reader = BufReader::with_capacity(64 * 1024, File::open(path)?);
    let mut skip_magic = [0u8; 8];
    reader.read_exact(&mut skip_magic)?;
    let _ver = read_u32(&mut reader)?;
    let header_len = read_u32(&mut reader)? as usize;
    reader.seek_relative(header_len as i64)?;

    let catalog_len = read_u32(&mut reader)? as usize;
    let mut catalog_bytes = vec![0u8; catalog_len];
    reader.read_exact(&mut catalog_bytes)?;
    let _validate_catalog: Catalog =
        serde_json::from_slice(&catalog_bytes).map_err(io::Error::other)?;

    let mut batch = WriteBatch::default();
    let mut batch_records = 0usize;
    let mut batch_bytes = 0usize;
    loop {
        let key_len = read_u32(&mut reader)?;
        if key_len == RECORD_EOF_SENTINEL {
            break;
        }
        let mut key = vec![0u8; key_len as usize];
        reader.read_exact(&mut key)?;
        let val_len = read_u32(&mut reader)?;
        let mut val = vec![0u8; val_len as usize];
        reader.read_exact(&mut val)?;
        batch_bytes += key.len() + val.len();
        batch_records += 1;
        batch.put(&key, &val);
        if batch_records >= INSTALL_BATCH_RECORDS || batch_bytes >= INSTALL_BATCH_BYTES {
            db.write_opt(batch, &nosync_opts)
                .map_err(io::Error::other)?;
            batch = WriteBatch::default();
            batch_records = 0;
            batch_bytes = 0;
        }
    }
    if batch_records > 0 {
        db.write_opt(batch, &nosync_opts)
            .map_err(io::Error::other)?;
    }

    // 3. Final atomic sync commit flipping applied metadata, catalog, and dropping install marker.
    #[derive(Serialize)]
    struct AppliedMetaView<'a> {
        applied: &'a Option<LogIdOf<C>>,
        membership: &'a StoredMembershipOf<C>,
    }
    let applied_json = serde_json::to_vec(&AppliedMetaView {
        applied: &header.applied,
        membership: &header.membership,
    })
    .map_err(io::Error::other)?;

    let mut final_batch = WriteBatch::default();
    final_batch.put(catalog_key, &catalog_bytes);
    final_batch.put(applied_meta_key, &applied_json);
    final_batch.delete(legacy_state_key);
    if let Some(rec) = published_record {
        final_batch.put(
            published_record_key,
            serde_json::to_vec(rec).map_err(io::Error::other)?,
        );
    }
    final_batch.delete(KEY_INSTALLING_SNAPSHOT);
    db.write_opt(final_batch, &sync_opts)
        .map_err(io::Error::other)?;
    db.flush_wal(true).map_err(io::Error::other)?;
    Ok(header)
}

pub(crate) fn write_current_pointer(snapshot_dir: &Path, filename: &str) -> io::Result<()> {
    let tmp = snapshot_dir.join("CURRENT.tmp");
    let dst = snapshot_dir.join(CURRENT_POINTER_FILE);
    let mut f = File::create(&tmp)?;
    f.write_all(filename.as_bytes())?;
    f.sync_all()?;
    drop(f);
    fs::rename(&tmp, &dst)?;
    Ok(())
}

pub(crate) fn prune_old_snapshots(snapshot_dir: &Path, keep_filename: &str) {
    let Ok(entries) = fs::read_dir(snapshot_dir) else {
        return;
    };
    for entry in entries.flatten() {
        let name = entry.file_name();
        let Some(name_str) = name.to_str() else {
            continue;
        };
        if name_str != keep_filename && name_str.starts_with("snap-") && name_str.ends_with(".bin")
        {
            let _ = fs::remove_file(entry.path());
        }
    }
}

fn read_u32<R: Read>(r: &mut R) -> io::Result<u32> {
    let mut b = [0u8; 4];
    r.read_exact(&mut b)?;
    Ok(u32::from_be_bytes(b))
}

// ── Chunked snapshot transfer receiver (follower side) ──────────────────────

struct IncomingTransfer {
    path: PathBuf,
    total_bytes: u64,
    expected_sha256: [u8; 32],
    received_bytes: u64,
}

/// Manages in-flight chunked snapshot transfers on a receiving voter without RAM buffering.
pub(crate) struct SnapshotReceiver {
    snapshot_dir: PathBuf,
    active: Mutex<HashMap<String, IncomingTransfer>>,
}

impl SnapshotReceiver {
    pub(crate) fn new(snapshot_dir: PathBuf) -> Self {
        Self {
            snapshot_dir,
            active: Mutex::new(HashMap::new()),
        }
    }

    pub(crate) fn begin(
        &self,
        snapshot_id: String,
        total_bytes: u64,
        expected_sha256: [u8; 32],
    ) -> io::Result<()> {
        fs::create_dir_all(&self.snapshot_dir)?;
        let safe_id: String = snapshot_id
            .chars()
            .filter(|c| c.is_ascii_alphanumeric() || *c == '-' || *c == '_')
            .collect();
        if safe_id.is_empty() {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "invalid snapshot_id",
            ));
        }
        let path = self.snapshot_dir.join(format!("incoming-{safe_id}.tmp"));
        let _ = File::create(&path)?;
        let mut guard = self.active.lock().unwrap();
        guard.insert(
            snapshot_id,
            IncomingTransfer {
                path,
                total_bytes,
                expected_sha256,
                received_bytes: 0,
            },
        );
        Ok(())
    }

    pub(crate) fn receive_chunk(
        &self,
        snapshot_id: &str,
        offset: u64,
        data: &[u8],
    ) -> io::Result<()> {
        if data.is_empty() || data.len() > SNAPSHOT_CHUNK_BYTES {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "invalid snapshot chunk size",
            ));
        }
        let mut guard = self.active.lock().unwrap();
        let entry = guard.get_mut(snapshot_id).ok_or_else(|| {
            io::Error::new(io::ErrorKind::NotFound, "unknown snapshot transfer id")
        })?;
        if offset < entry.received_bytes {
            // Accept idempotent duplicate chunks only if bytes match exactly.
            let end = offset
                .checked_add(data.len() as u64)
                .ok_or_else(|| io::Error::new(io::ErrorKind::InvalidInput, "offset overflow"))?;
            if end > entry.received_bytes {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidInput,
                    "overlapping partial snapshot chunk",
                ));
            }
            let mut file = File::open(&entry.path)?;
            file.seek(SeekFrom::Start(offset))?;
            let mut existing = vec![0u8; data.len()];
            file.read_exact(&mut existing)?;
            if existing != data {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidData,
                    "conflicting duplicate snapshot chunk",
                ));
            }
            return Ok(());
        }
        if offset != entry.received_bytes {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                format!(
                    "non-sequential snapshot chunk offset {offset} (expected {})",
                    entry.received_bytes
                ),
            ));
        }
        let new_end = offset
            .checked_add(data.len() as u64)
            .ok_or_else(|| io::Error::new(io::ErrorKind::InvalidInput, "offset overflow"))?;
        if new_end > entry.total_bytes {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "snapshot chunk exceeds declared total_bytes",
            ));
        }
        let mut file = OpenOptions::new().write(true).open(&entry.path)?;
        file.seek(SeekFrom::Start(offset))?;
        file.write_all(data)?;
        entry.received_bytes = new_end;
        Ok(())
    }

    pub(crate) fn finish(
        &self,
        snapshot_id: &str,
        expected_cluster: &str,
    ) -> io::Result<SnapshotHandle> {
        let entry = self
            .active
            .lock()
            .unwrap()
            .remove(snapshot_id)
            .ok_or_else(|| {
                io::Error::new(io::ErrorKind::NotFound, "unknown snapshot transfer id")
            })?;
        if entry.received_bytes != entry.total_bytes {
            let _ = fs::remove_file(&entry.path);
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "incomplete snapshot transfer",
            ));
        }
        let file = File::open(&entry.path)?;
        file.sync_all()?;
        drop(file);
        match verify_snapshot_file(
            &entry.path,
            expected_cluster,
            Some(entry.total_bytes),
            Some(entry.expected_sha256),
        ) {
            Ok((_header, byte_len, sha256)) => Ok(SnapshotHandle {
                path: entry.path,
                snapshot_id: snapshot_id.to_owned(),
                byte_len,
                sha256,
            }),
            Err(err) => {
                let _ = fs::remove_file(&entry.path);
                Err(err)
            }
        }
    }

    pub(crate) fn cancel(&self, snapshot_id: &str) {
        if let Some(entry) = self.active.lock().unwrap().remove(snapshot_id) {
            let _ = fs::remove_file(&entry.path);
        }
    }
}
