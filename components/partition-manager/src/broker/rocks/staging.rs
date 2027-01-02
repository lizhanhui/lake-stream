//! RocksDB executor for bounded multi-part version staging (`BeginVersion`, `PutPart`,
//! `CommitVersion`, `AbortVersion`, `ReadBlobChunk`), including typed binding materialization.

use std::collections::HashSet;
use std::io;

use aws_lc_rs::digest;
use bytes::Bytes;
use partition_api::broker::{
    BeginVersionResult, BindingDestinationType, BindingRecord, BrokerCaller, BrokerError,
    BrokerMutation, BrokerResult, CommitVersionResult, MAX_BROKER_BLOB_CHUNK_BYTES, PutPartResult,
    ReadBlobChunkRequest, ReadBlobChunkResult, StagingKind, TopicState,
    encode_binding_part_canonical,
};
use rocksdb::{DB, Direction, IteratorMode, SnapshotWithThreadMode};
use uuid::Uuid;

use super::topics::{TopicStateRecord, alloc_binding_id};
use super::{BatchOps, db_get, snap_get};
use crate::broker::keys::{
    PREFIX_STAGE_META, binding_gen_prefix, binding_key, stage_expiry_key, stage_meta_key,
    stage_part_key, topic_key,
};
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

pub(super) fn caller_peer(caller: &BrokerCaller) -> Result<(i32, u64), BrokerError> {
    match caller {
        BrokerCaller::Registered(p) => Ok((p.broker_id, p.incarnation_id)),
        BrokerCaller::Boot(_) => Err(BrokerError::Invalid {
            message: "staging requires a registered broker caller".into(),
        }),
    }
}

pub(super) fn delete_generation_bindings(
    db: &DB,
    ops: &mut BatchOps,
    topic_id: Uuid,
    bindings_gen: u64,
) -> io::Result<()> {
    let prefix = binding_gen_prefix(BindingDestinationType::Stream as u8, topic_id, bindings_gen);
    for item in db.iterator(IteratorMode::From(&prefix, Direction::Forward)) {
        let (k, _) = item.map_err(io::Error::other)?;
        if !k.starts_with(&prefix) {
            break;
        }
        ops.delete(k.to_vec());
    }
    Ok(())
}

/// Verify and atomically claim a sealed `TopicBindings` generation for `BeginTopic` (create)
/// or `ChangeBindings(CommitStaged)` (replacement).
#[allow(clippy::too_many_arguments)]
pub(super) fn claim_sealed_binding_generation(
    db: &DB,
    ops: &mut BatchOps,
    caller: &BrokerCaller,
    topic_id: Uuid,
    bindings_gen: u64,
    is_create: bool,
    expected_op_id: Option<Uuid>,
    expected_base_version: u64,
    expected_default_filter: &str,
    now_ms: u64,
) -> io::Result<Result<(), BrokerError>> {
    let (caller_bid, caller_inc) = match caller_peer(caller) {
        Ok(p) => p,
        Err(e) => return Ok(Err(e)),
    };
    let mk = stage_meta_key(
        StagingKind::TopicBindings,
        topic_id.as_bytes(),
        bindings_gen,
    );
    let Some(mut meta): Option<StagedVersionMeta> = db_get(db, &mk)? else {
        return Ok(Err(BrokerError::NotFound));
    };
    if !meta.committed || meta.claimed {
        return Ok(Err(BrokerError::Conflict {
            current_version: meta.base_version,
        }));
    }
    if meta.expires_at_ms <= now_ms {
        return Ok(Err(BrokerError::Expired));
    }
    if meta.caller_broker_id != caller_bid || meta.caller_incarnation_id != caller_inc {
        return Ok(Err(BrokerError::Fenced));
    }
    if meta.is_create != is_create || meta.base_version != expected_base_version {
        return Ok(Err(BrokerError::Conflict {
            current_version: meta.base_version,
        }));
    }
    if let Some(op_id) = expected_op_id
        && meta.operation_id != Some(op_id)
    {
        return Ok(Err(BrokerError::Conflict {
            current_version: meta.base_version,
        }));
    }
    if meta.default_filter.as_deref() != Some(expected_default_filter) {
        return Ok(Err(BrokerError::Invalid {
            message: "staged default_filter does not match topic default_filter".into(),
        }));
    }
    let def_k = binding_key(
        BindingDestinationType::Stream as u8,
        topic_id,
        bindings_gen,
        expected_default_filter,
    );
    let Some(def_row) = db_get::<BindingRecord>(db, &def_k)? else {
        return Ok(Err(BrokerError::Invalid {
            message: "sealed staged generation missing protected default binding".into(),
        }));
    };
    if !def_row.is_default {
        return Ok(Err(BrokerError::Invalid {
            message: "staged default binding is not marked protected".into(),
        }));
    }
    meta.claimed = true;
    ops.put(mk, &meta)?;
    ops.delete(stage_expiry_key(meta.expires_at_ms, meta.staged_version));
    Ok(Ok(()))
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
    caller: &BrokerCaller,
    op: &BrokerMutation,
    now_ms: u64,
) -> io::Result<Result<BrokerResult, BrokerError>> {
    let (caller_bid, caller_inc) = match caller_peer(caller) {
        Ok(p) => p,
        Err(e) => return Ok(Err(e)),
    };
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

            let topic_id_for_bindings = if req.kind == StagingKind::TopicBindings {
                let Ok(tid) = Uuid::from_slice(&req.owner_key) else {
                    return Ok(Err(BrokerError::Invalid {
                        message: "TopicBindings owner_key must be 16-byte topic UUID".into(),
                    }));
                };
                let Some(def_filter) = req.default_filter.as_deref() else {
                    return Ok(Err(BrokerError::Invalid {
                        message: "TopicBindings BeginVersion requires default_filter".into(),
                    }));
                };
                if req.is_create {
                    if req.base_version != 0 {
                        return Ok(Err(BrokerError::Invalid {
                            message: "TopicBindings create intent requires base_version == 0"
                                .into(),
                        }));
                    }
                    if db_get::<TopicStateRecord>(db, &topic_key(tid))?.is_some() {
                        return Ok(Err(BrokerError::Exists));
                    }
                } else {
                    let Some(rec) = db_get::<TopicStateRecord>(db, &topic_key(tid))? else {
                        return Ok(Err(BrokerError::NotFound));
                    };
                    if rec.state != TopicState::Active || rec.bindings_version != req.base_version {
                        return Ok(Err(BrokerError::Conflict {
                            current_version: rec.bindings_version,
                        }));
                    }
                    if rec.spec.default_filter != def_filter {
                        return Ok(Err(BrokerError::Invalid {
                            message: "default_filter mismatch on replacement BeginVersion".into(),
                        }));
                    }
                }
                Some((tid, def_filter.to_owned()))
            } else {
                None
            };

            let staged_version = counters.next_staged_version.max(2);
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
                caller_broker_id: caller_bid,
                caller_incarnation_id: caller_inc,
                operation_id: req.operation_id,
                is_create: req.is_create,
                default_filter: req.default_filter.clone(),
                claimed: false,
            };
            let mk = stage_meta_key(req.kind, &req.owner_key, staged_version);
            ops.put(mk.clone(), &meta)?;
            ops.put_raw(stage_expiry_key(expires_at_ms, staged_version), mk);

            if let Some((tid, def_filter)) = topic_id_for_bindings {
                let bid = alloc_binding_id(counters)?;
                let def_row = BindingRecord {
                    binding_id: bid,
                    destination_type: BindingDestinationType::Stream,
                    destination_id: tid,
                    bindings_gen: staged_version,
                    topic_filter: def_filter.clone(),
                    is_default: true,
                };
                ops.put(
                    binding_key(
                        BindingDestinationType::Stream as u8,
                        tid,
                        staged_version,
                        &def_filter,
                    ),
                    &def_row,
                )?;
            }

            Ok(Ok(BrokerResult::BeginVersion(BeginVersionResult {
                staged_version,
            })))
        }
        BrokerMutation::PutPart(req) => {
            let mk = stage_meta_key(req.kind, &req.owner_key, req.staged_version);
            let Some(mut meta): Option<StagedVersionMeta> = db_get(db, &mk)? else {
                return Ok(Err(BrokerError::NotFound));
            };
            if meta.caller_broker_id != caller_bid || meta.caller_incarnation_id != caller_inc {
                return Ok(Err(BrokerError::Fenced));
            }
            if meta.committed || meta.claimed {
                return Ok(Err(BrokerError::Conflict {
                    current_version: meta.staged_version,
                }));
            }
            if meta.expires_at_ms <= now_ms {
                return Ok(Err(BrokerError::Expired));
            }

            let part_bytes: Vec<u8> = if req.kind == StagingKind::TopicBindings {
                encode_binding_part_canonical(&req.filters)
            } else {
                if req.payload.len() > MAX_BROKER_BLOB_CHUNK_BYTES {
                    return Ok(Err(BrokerError::Invalid {
                        message: "staged part exceeds 64 KiB chunk limit".into(),
                    }));
                }
                req.payload.to_vec()
            };
            let actual_sha: [u8; 32] = digest::digest(&digest::SHA256, &part_bytes)
                .as_ref()
                .try_into()
                .expect("SHA-256 is 32 bytes");
            if actual_sha != req.payload_sha256 {
                return Ok(Err(BrokerError::Invalid {
                    message: "staged part SHA-256 mismatch".into(),
                }));
            }

            // Duplicate part check: identical retry returns idempotent ack without allocating IDs.
            if req.ordinal < meta.next_ordinal {
                let pk = stage_part_key(req.kind, &req.owner_key, req.staged_version, req.ordinal);
                if let Some(existing) = db_get_part(db, &pk)? {
                    if existing.payload_sha256 == req.payload_sha256
                        && existing.records_in_part == req.records_in_part
                    {
                        return Ok(Ok(BrokerResult::PutPart(PutPartResult {
                            staged_version: meta.staged_version,
                            next_ordinal: meta.next_ordinal,
                        })));
                    }
                    return Ok(Err(BrokerError::RequestMismatch));
                }
            }
            if req.ordinal != meta.next_ordinal {
                return Ok(Err(BrokerError::Invalid {
                    message: format!(
                        "non-sequential part ordinal {}, expected {}",
                        req.ordinal, meta.next_ordinal
                    ),
                }));
            }

            let part_logical_bytes: u64 = if req.kind == StagingKind::TopicBindings {
                req.filters.iter().map(|f| f.len() as u64).sum()
            } else {
                req.payload.len() as u64
            };
            let new_bytes = meta.uploaded_bytes.saturating_add(part_logical_bytes);
            let new_records = meta.uploaded_records.saturating_add(req.records_in_part);
            if new_bytes > meta.expected_bytes || new_records > meta.expected_records {
                return Ok(Err(BrokerError::Capacity {
                    message: "staged part exceeds declared expected_bytes/expected_records".into(),
                }));
            }

            if req.kind == StagingKind::TopicBindings {
                let tid = Uuid::from_slice(&req.owner_key).map_err(|_| {
                    io::Error::new(
                        io::ErrorKind::InvalidData,
                        "corrupt TopicBindings owner_key",
                    )
                })?;
                let def_filter = meta.default_filter.as_deref().unwrap_or("");
                let dest = BindingDestinationType::Stream as u8;
                let mut seen_in_part = HashSet::with_capacity(req.filters.len());
                for f in &req.filters {
                    if f == def_filter {
                        return Ok(Err(BrokerError::Invalid {
                            message: "staged custom binding cannot override protected default"
                                .into(),
                        }));
                    }
                    if !seen_in_part.insert(f.as_str()) {
                        return Ok(Err(BrokerError::Invalid {
                            message: format!("duplicate filter '{f}' within staged part"),
                        }));
                    }
                    let bk = binding_key(dest, tid, req.staged_version, f);
                    if db_get::<BindingRecord>(db, &bk)?.is_some() {
                        return Ok(Err(BrokerError::Invalid {
                            message: format!("duplicate filter '{f}' across staged parts"),
                        }));
                    }
                }
                for f in &req.filters {
                    let bid = alloc_binding_id(counters)?;
                    let row = BindingRecord {
                        binding_id: bid,
                        destination_type: BindingDestinationType::Stream,
                        destination_id: tid,
                        bindings_gen: req.staged_version,
                        topic_filter: f.clone(),
                        is_default: false,
                    };
                    ops.put(binding_key(dest, tid, req.staged_version, f), &row)?;
                }
            }

            let pk = stage_part_key(req.kind, &req.owner_key, req.staged_version, req.ordinal);
            let part = StagedPartRecord {
                records_in_part: req.records_in_part,
                payload_sha256: req.payload_sha256,
                payload: part_bytes,
            };
            ops.put_raw(pk, part.encode());
            meta.uploaded_bytes = new_bytes;
            meta.uploaded_records = new_records;
            meta.next_ordinal += 1;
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
            if meta.caller_broker_id != caller_bid || meta.caller_incarnation_id != caller_inc {
                return Ok(Err(BrokerError::Fenced));
            }
            if meta.claimed {
                return Ok(Err(BrokerError::Conflict {
                    current_version: meta.staged_version,
                }));
            }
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
                    message: format!(
                        "staged upload incomplete: uploaded {}/{} bytes, {}/{} records",
                        meta.uploaded_bytes,
                        meta.expected_bytes,
                        meta.uploaded_records,
                        meta.expected_records
                    ),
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
            if req.kind == StagingKind::TopicBindings {
                let tid = Uuid::from_slice(&req.owner_key).map_err(|_| {
                    io::Error::new(
                        io::ErrorKind::InvalidData,
                        "corrupt TopicBindings owner_key",
                    )
                })?;
                let def_filter = meta.default_filter.as_deref().unwrap_or("");
                let def_k = binding_key(
                    BindingDestinationType::Stream as u8,
                    tid,
                    req.staged_version,
                    def_filter,
                );
                if db_get::<BindingRecord>(db, &def_k)?.is_none() {
                    return Ok(Err(BrokerError::Invalid {
                        message: "protected default binding missing at seal".into(),
                    }));
                }
            }
            meta.committed = true;
            ops.put(mk, &meta)?;
            // For GroupSnapshot (legacy M2 test), drop expiry on commit; for TopicBindings, keep
            // expiry until claimed by BeginTopic / ChangeBindings(CommitStaged) so abandoned seals expire.
            if req.kind != StagingKind::TopicBindings {
                ops.delete(stage_expiry_key(meta.expires_at_ms, meta.staged_version));
            }
            Ok(Ok(BrokerResult::CommitVersion(CommitVersionResult {
                committed_version: meta.staged_version,
            })))
        }
        BrokerMutation::AbortVersion(req) => {
            let mk = stage_meta_key(req.kind, &req.owner_key, req.staged_version);
            let Some(meta): Option<StagedVersionMeta> = db_get(db, &mk)? else {
                return Ok(Ok(BrokerResult::Ack));
            };
            if meta.caller_broker_id != caller_bid || meta.caller_incarnation_id != caller_inc {
                return Ok(Err(BrokerError::Fenced));
            }
            if meta.claimed || (meta.kind != StagingKind::TopicBindings && meta.committed) {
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
            if req.kind == StagingKind::TopicBindings
                && let Ok(tid) = Uuid::from_slice(&req.owner_key)
            {
                delete_generation_bindings(db, ops, tid, req.staged_version)?;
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
        let counts_against_quota = if meta.kind == StagingKind::TopicBindings {
            !meta.claimed
        } else {
            !meta.committed
        };
        if counts_against_quota {
            cluster_bytes = cluster_bytes.saturating_add(meta.expected_bytes);
            if meta.owner_key.as_slice() == owner_key {
                owner_bytes = owner_bytes.saturating_add(meta.expected_bytes);
            }
        }
    }
    Ok((owner_bytes, cluster_bytes))
}
