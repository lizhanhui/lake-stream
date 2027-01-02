//! RocksDB executor for bounded multi-part version staging (`BeginVersion`, `PutPart`,
//! `CommitVersion`, `AbortVersion`, `ReadBlobChunk`).

use std::io;

use aws_lc_rs::digest;
use bytes::Bytes;
use partition_api::broker::{
    BeginVersionResult, BrokerError, BrokerMutation, BrokerResult, CommitVersionResult,
    MAX_BROKER_BLOB_CHUNK_BYTES, PutPartResult, ReadBlobChunkRequest, ReadBlobChunkResult,
};
use rocksdb::{DB, Direction, IteratorMode, SnapshotWithThreadMode};

use super::{BatchOps, db_get, snap_get};
use crate::broker::keys::{PREFIX_STAGE_META, stage_expiry_key, stage_meta_key, stage_part_key};
use crate::broker::{
    BrokerCounters, MAX_STAGED_BYTES_CLUSTER, MAX_STAGED_BYTES_PER_OWNER,
    MAX_STAGED_BYTES_PER_UPLOAD, STAGED_UPLOAD_TTL_MS, StagedVersionMeta,
};

struct StagedPartRecord {
    records_in_part: u32,
    payload_sha256: [u8; 32],
    payload: Vec<u8>,
}

impl StagedPartRecord {
    fn encode(&self) -> Vec<u8> {
        let mut out = Vec::with_capacity(4 + 32 + self.payload.len());
        out.extend_from_slice(&self.records_in_part.to_be_bytes());
        out.extend_from_slice(&self.payload_sha256);
        out.extend_from_slice(&self.payload);
        out
    }

    fn decode(raw: &[u8]) -> io::Result<Self> {
        if raw.len() < 36 {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "truncated staged part record",
            ));
        }
        let records_in_part = u32::from_be_bytes(raw[0..4].try_into().unwrap());
        let payload_sha256: [u8; 32] = raw[4..36].try_into().unwrap();
        let payload = raw[36..].to_vec();
        Ok(Self {
            records_in_part,
            payload_sha256,
            payload,
        })
    }
}

fn db_get_part(db: &DB, key: &[u8]) -> io::Result<Option<StagedPartRecord>> {
    db.get(key)
        .map_err(io::Error::other)?
        .map(|raw| StagedPartRecord::decode(&raw))
        .transpose()
}

fn snap_get_part(
    snap: &SnapshotWithThreadMode<'_, DB>,
    key: &[u8],
) -> io::Result<Option<StagedPartRecord>> {
    snap.get(key)
        .map_err(io::Error::other)?
        .map(|raw| StagedPartRecord::decode(&raw))
        .transpose()
}

pub(super) fn execute_read_blob_chunk(
    snap: &SnapshotWithThreadMode<'_, DB>,
    req: &ReadBlobChunkRequest,
) -> io::Result<Result<BrokerResult, BrokerError>> {
    let mk = stage_meta_key(req.kind, &req.owner_key, req.version);
    let Some(meta): Option<StagedVersionMeta> = snap_get(snap, &mk)? else {
        return Ok(Err(BrokerError::NotFound));
    };
    let pk = stage_part_key(req.kind, &req.owner_key, req.version, req.chunk_ordinal);
    let Some(part) = snap_get_part(snap, &pk)? else {
        return Ok(Err(BrokerError::NotFound));
    };
    let has_more = req.chunk_ordinal + 1 < meta.next_ordinal;
    Ok(Ok(BrokerResult::ReadBlobChunk(ReadBlobChunkResult {
        total_bytes: meta.uploaded_bytes,
        chunk: Bytes::from(part.payload),
        has_more,
    })))
}

pub(super) fn apply_mutation(
    db: &DB,
    ops: &mut BatchOps,
    counters: &mut BrokerCounters,
    op: &BrokerMutation,
    now_ms: u64,
) -> io::Result<Result<BrokerResult, BrokerError>> {
    match op {
        BrokerMutation::BeginVersion(req) => {
            if req.expected_bytes > MAX_STAGED_BYTES_PER_UPLOAD {
                return Ok(Err(BrokerError::Capacity {
                    message: "staged upload exceeds per-upload byte limit".into(),
                }));
            }
            let (owner_bytes, cluster_bytes) = sum_active_staging_bytes(db, &req.owner_key)?;
            if owner_bytes.saturating_add(req.expected_bytes) > MAX_STAGED_BYTES_PER_OWNER {
                return Ok(Err(BrokerError::Capacity {
                    message: "owner staging quota exceeded".into(),
                }));
            }
            if cluster_bytes.saturating_add(req.expected_bytes) > MAX_STAGED_BYTES_CLUSTER {
                return Ok(Err(BrokerError::Capacity {
                    message: "cluster staging quota exceeded".into(),
                }));
            }

            let staged_version = counters.next_staged_version;
            let Some(next) = staged_version.checked_add(1) else {
                return Ok(Err(BrokerError::Capacity {
                    message: "staged version counter exhausted".into(),
                }));
            };
            counters.next_staged_version = next;

            let expires_at_ms = now_ms.saturating_add(STAGED_UPLOAD_TTL_MS);
            let meta = StagedVersionMeta {
                owner_key: req.owner_key.to_vec(),
                kind: req.kind,
                staged_version,
                base_version: req.base_version,
                expected_records: req.expected_records,
                expected_bytes: req.expected_bytes,
                uploaded_records: 0,
                uploaded_bytes: 0,
                next_ordinal: 0,
                created_at_ms: now_ms,
                expires_at_ms,
                committed: false,
            };
            let mk = stage_meta_key(req.kind, &req.owner_key, staged_version);
            ops.put(mk.clone(), &meta)?;
            ops.put_raw(stage_expiry_key(expires_at_ms, staged_version), mk);

            Ok(Ok(BrokerResult::BeginVersion(BeginVersionResult {
                staged_version,
            })))
        }
        BrokerMutation::PutPart(req) => {
            if req.payload.len() > MAX_BROKER_BLOB_CHUNK_BYTES {
                return Ok(Err(BrokerError::Invalid {
                    message: "staged part exceeds 64 KiB chunk limit".into(),
                }));
            }
            let actual_sha: [u8; 32] = digest::digest(&digest::SHA256, &req.payload)
                .as_ref()
                .try_into()
                .expect("SHA-256 is 32 bytes");
            if actual_sha != req.payload_sha256 {
                return Ok(Err(BrokerError::Invalid {
                    message: "staged part SHA-256 mismatch".into(),
                }));
            }
            let mk = stage_meta_key(req.kind, &req.owner_key, req.staged_version);
            let Some(mut meta): Option<StagedVersionMeta> = db_get(db, &mk)? else {
                return Ok(Err(BrokerError::NotFound));
            };
            if meta.committed {
                return Ok(Err(BrokerError::Conflict {
                    current_version: meta.staged_version,
                }));
            }
            if meta.expires_at_ms <= now_ms {
                return Ok(Err(BrokerError::Expired));
            }
            let pk = stage_part_key(req.kind, &req.owner_key, req.staged_version, req.ordinal);
            if req.ordinal < meta.next_ordinal {
                let Some(existing) = db_get_part(db, &pk)? else {
                    return Ok(Err(BrokerError::Invalid {
                        message: "missing prior staged part".into(),
                    }));
                };
                if existing.payload_sha256 == req.payload_sha256
                    && existing.records_in_part == req.records_in_part
                    && existing.payload == req.payload.as_ref()
                {
                    return Ok(Ok(BrokerResult::PutPart(PutPartResult {
                        staged_version: meta.staged_version,
                        next_ordinal: meta.next_ordinal,
                    })));
                }
                return Ok(Err(BrokerError::Conflict {
                    current_version: meta.next_ordinal as u64,
                }));
            }
            if req.ordinal > meta.next_ordinal {
                return Ok(Err(BrokerError::Invalid {
                    message: format!(
                        "non-sequential staged part ordinal {} (expected {})",
                        req.ordinal, meta.next_ordinal
                    ),
                }));
            }
            let new_bytes = meta.uploaded_bytes.saturating_add(req.payload.len() as u64);
            let new_records = meta.uploaded_records.saturating_add(req.records_in_part);
            if new_bytes > meta.expected_bytes || new_records > meta.expected_records {
                return Ok(Err(BrokerError::Invalid {
                    message: "staged part exceeds declared expected_bytes or expected_records"
                        .into(),
                }));
            }
            meta.uploaded_bytes = new_bytes;
            meta.uploaded_records = new_records;
            meta.next_ordinal += 1;
            let part = StagedPartRecord {
                records_in_part: req.records_in_part,
                payload_sha256: req.payload_sha256,
                payload: req.payload.to_vec(),
            };
            ops.put_raw(pk, part.encode());
            ops.put(mk, &meta)?;
            Ok(Ok(BrokerResult::PutPart(PutPartResult {
                staged_version: meta.staged_version,
                next_ordinal: meta.next_ordinal,
            })))
        }
        BrokerMutation::CommitVersion(req) => {
            let mk = stage_meta_key(req.kind, &req.owner_key, req.staged_version);
            let Some(mut meta): Option<StagedVersionMeta> = db_get(db, &mk)? else {
                return Ok(Err(BrokerError::NotFound));
            };
            if meta.committed {
                return Ok(Ok(BrokerResult::CommitVersion(CommitVersionResult {
                    committed_version: meta.staged_version,
                })));
            }
            if meta.expires_at_ms <= now_ms {
                return Ok(Err(BrokerError::Expired));
            }
            if meta.base_version != req.base_version {
                return Ok(Err(BrokerError::Conflict {
                    current_version: meta.base_version,
                }));
            }
            if meta.uploaded_bytes != meta.expected_bytes
                || meta.uploaded_records != meta.expected_records
            {
                return Ok(Err(BrokerError::Invalid {
                    message: "staged upload incomplete".into(),
                }));
            }
            let mut hasher = digest::Context::new(&digest::SHA256);
            for ord in 0..meta.next_ordinal {
                let pk = stage_part_key(req.kind, &req.owner_key, req.staged_version, ord);
                let Some(part) = db_get_part(db, &pk)? else {
                    return Ok(Err(BrokerError::Invalid {
                        message: "missing staged part during finalize".into(),
                    }));
                };
                hasher.update(&part.payload);
            }
            let computed: [u8; 32] = hasher
                .finish()
                .as_ref()
                .try_into()
                .expect("SHA-256 is 32 bytes");
            if computed != req.total_sha256 {
                return Ok(Err(BrokerError::Invalid {
                    message: "staged upload rolling digest mismatch".into(),
                }));
            }
            meta.committed = true;
            ops.put(mk, &meta)?;
            ops.delete(stage_expiry_key(meta.expires_at_ms, meta.staged_version));
            Ok(Ok(BrokerResult::CommitVersion(CommitVersionResult {
                committed_version: meta.staged_version,
            })))
        }
        BrokerMutation::AbortVersion(req) => {
            let mk = stage_meta_key(req.kind, &req.owner_key, req.staged_version);
            let Some(meta): Option<StagedVersionMeta> = db_get(db, &mk)? else {
                return Ok(Ok(BrokerResult::Ack));
            };
            if meta.committed {
                return Ok(Err(BrokerError::Conflict {
                    current_version: meta.staged_version,
                }));
            }
            ops.delete(mk);
            ops.delete(stage_expiry_key(meta.expires_at_ms, meta.staged_version));
            for ord in 0..meta.next_ordinal {
                ops.delete(stage_part_key(
                    req.kind,
                    &req.owner_key,
                    req.staged_version,
                    ord,
                ));
            }
            Ok(Ok(BrokerResult::Ack))
        }
        _ => Ok(Err(BrokerError::Invalid {
            message: "unsupported staging mutation".into(),
        })),
    }
}

fn sum_active_staging_bytes(db: &DB, owner_key: &[u8]) -> io::Result<(u64, u64)> {
    let mut owner_bytes = 0u64;
    let mut cluster_bytes = 0u64;
    for item in db.iterator(IteratorMode::From(PREFIX_STAGE_META, Direction::Forward)) {
        let (k, v) = item.map_err(io::Error::other)?;
        if !k.starts_with(PREFIX_STAGE_META) {
            break;
        }
        let meta: StagedVersionMeta = serde_json::from_slice(&v).map_err(io::Error::other)?;
        if meta.committed {
            continue;
        }
        cluster_bytes = cluster_bytes.saturating_add(meta.expected_bytes);
        if meta.owner_key.as_slice() == owner_key {
            owner_bytes = owner_bytes.saturating_add(meta.expected_bytes);
        }
    }
    Ok((owner_bytes, cluster_bytes))
}
