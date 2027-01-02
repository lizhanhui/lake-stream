//! MySQL executor for bounded multi-part version staging (`BeginVersion`, `PutPart`,
//! `CommitVersion`, `AbortVersion`, `ReadBlobChunk`), including typed binding materialization.

use std::collections::HashSet;

use aws_lc_rs::digest;
use bytes::Bytes;
use partition_api::broker::{
    BeginVersionResult, BindingDestinationType, BrokerCaller, BrokerError, BrokerMutation,
    BrokerResult, CommitVersionResult, MAX_BROKER_BLOB_CHUNK_BYTES, PutPartResult,
    ReadBlobChunkRequest, ReadBlobChunkResult, StagingKind, TopicState,
    encode_binding_part_canonical,
};
use sqlx::{MySql, Row, Transaction};
use uuid::Uuid;

use super::topics::{alloc_binding_id, load_topic_by_id_tx};
use crate::Result;
use crate::broker::{
    BrokerCounters, MAX_STAGED_BYTES_CLUSTER, MAX_STAGED_BYTES_PER_OWNER,
    MAX_STAGED_BYTES_PER_UPLOAD, STAGED_UPLOAD_TTL_MS,
};

fn caller_peer(caller: &BrokerCaller) -> std::result::Result<(i32, u64), BrokerError> {
    match caller {
        BrokerCaller::Registered(p) => Ok((p.broker_id, p.incarnation_id)),
        BrokerCaller::Boot(_) => Err(BrokerError::Invalid {
            message: "staging requires a registered broker caller".into(),
        }),
    }
}

pub(super) async fn delete_generation_bindings_tx(
    tx: &mut Transaction<'_, MySql>,
    topic_id: Uuid,
    bindings_gen: u64,
) -> Result<()> {
    sqlx::query(
        "DELETE FROM pm_broker_binding
         WHERE destination_type = ? AND destination_id = ? AND bindings_gen = ?",
    )
    .bind(BindingDestinationType::Stream as u8)
    .bind(topic_id.as_bytes().as_slice())
    .bind(bindings_gen)
    .execute(&mut **tx)
    .await?;
    Ok(())
}

/// Verify and atomically claim a sealed `TopicBindings` generation for `BeginTopic` (create)
/// or `ChangeBindings(CommitStaged)` (replacement).
#[allow(clippy::too_many_arguments)]
pub(super) async fn claim_sealed_binding_generation_tx(
    tx: &mut Transaction<'_, MySql>,
    caller: &BrokerCaller,
    topic_id: Uuid,
    bindings_gen: u64,
    is_create: bool,
    expected_op_id: Option<Uuid>,
    expected_base_version: u64,
    expected_default_filter: &str,
    now_ms: u64,
) -> Result<std::result::Result<(), BrokerError>> {
    let (caller_bid, caller_inc) = match caller_peer(caller) {
        Ok(p) => p,
        Err(e) => return Ok(Err(e)),
    };
    let row = sqlx::query(
        "SELECT base_version, expires_at_ms, committed, caller_broker_id, caller_incarnation_id,
                operation_id, is_create, default_filter, claimed
         FROM pm_broker_staged_version
         WHERE kind = ? AND owner_key = ? AND staged_version = ? FOR UPDATE",
    )
    .bind(StagingKind::TopicBindings as u8)
    .bind(topic_id.as_bytes().as_slice())
    .bind(bindings_gen)
    .fetch_optional(&mut **tx)
    .await?;
    let Some(row) = row else {
        return Ok(Err(BrokerError::NotFound));
    };
    let base_version: u64 = row.get("base_version");
    let expires_at_ms: u64 = row.get("expires_at_ms");
    let committed = row.get::<i8, _>("committed") != 0;
    let claimed = row.get::<i8, _>("claimed") != 0;
    let meta_bid: i32 = row.get("caller_broker_id");
    let meta_inc: u64 = row.get("caller_incarnation_id");
    let op_id_bytes: Option<Vec<u8>> = row.get("operation_id");
    let meta_op_id = op_id_bytes.and_then(|b| Uuid::from_slice(&b).ok());
    let meta_is_create = row.get::<i8, _>("is_create") != 0;
    let def_bytes: Option<Vec<u8>> = row.get("default_filter");
    let meta_default_filter = def_bytes.and_then(|b| String::from_utf8(b).ok());

    if !committed || claimed {
        return Ok(Err(BrokerError::Conflict {
            current_version: base_version,
        }));
    }
    if expires_at_ms <= now_ms {
        return Ok(Err(BrokerError::Expired));
    }
    if meta_bid != caller_bid || meta_inc != caller_inc {
        return Ok(Err(BrokerError::Fenced));
    }
    if meta_is_create != is_create || base_version != expected_base_version {
        return Ok(Err(BrokerError::Conflict {
            current_version: base_version,
        }));
    }
    if let Some(op_id) = expected_op_id
        && meta_op_id != Some(op_id)
    {
        return Ok(Err(BrokerError::Conflict {
            current_version: base_version,
        }));
    }
    if meta_default_filter.as_deref() != Some(expected_default_filter) {
        return Ok(Err(BrokerError::Invalid {
            message: "staged default_filter does not match topic default_filter".into(),
        }));
    }
    let has_default: Option<i32> = sqlx::query_scalar(
        "SELECT 1 FROM pm_broker_binding
         WHERE destination_type = ? AND destination_id = ? AND bindings_gen = ?
           AND topic_filter = ? AND is_default = 1",
    )
    .bind(BindingDestinationType::Stream as u8)
    .bind(topic_id.as_bytes().as_slice())
    .bind(bindings_gen)
    .bind(expected_default_filter.as_bytes())
    .fetch_optional(&mut **tx)
    .await?;
    if has_default.is_none() {
        return Ok(Err(BrokerError::Invalid {
            message: "sealed staged generation missing protected default binding".into(),
        }));
    }
    sqlx::query(
        "UPDATE pm_broker_staged_version SET claimed = 1
         WHERE kind = ? AND owner_key = ? AND staged_version = ?",
    )
    .bind(StagingKind::TopicBindings as u8)
    .bind(topic_id.as_bytes().as_slice())
    .bind(bindings_gen)
    .execute(&mut **tx)
    .await?;
    Ok(Ok(()))
}

pub(super) async fn execute_read_blob_chunk(
    tx: &mut Transaction<'_, MySql>,
    req: &ReadBlobChunkRequest,
) -> Result<std::result::Result<BrokerResult, BrokerError>> {
    let meta: Option<(u64, u32)> = sqlx::query_as(
        "SELECT uploaded_bytes, next_ordinal FROM pm_broker_staged_version
         WHERE kind = ? AND owner_key = ? AND staged_version = ?",
    )
    .bind(req.kind as u8)
    .bind(req.owner_key.as_ref())
    .bind(req.version)
    .fetch_optional(&mut **tx)
    .await?;
    let Some((total_bytes, next_ordinal)) = meta else {
        return Ok(Err(BrokerError::NotFound));
    };
    let payload: Option<Vec<u8>> = sqlx::query_scalar(
        "SELECT payload FROM pm_broker_staged_part
         WHERE kind = ? AND owner_key = ? AND staged_version = ? AND ordinal = ?",
    )
    .bind(req.kind as u8)
    .bind(req.owner_key.as_ref())
    .bind(req.version)
    .bind(req.chunk_ordinal)
    .fetch_optional(&mut **tx)
    .await?;
    let Some(chunk) = payload else {
        return Ok(Err(BrokerError::NotFound));
    };
    Ok(Ok(BrokerResult::ReadBlobChunk(ReadBlobChunkResult {
        total_bytes,
        chunk: Bytes::from(chunk),
        has_more: req.chunk_ordinal + 1 < next_ordinal,
    })))
}

pub(super) async fn apply_mutation(
    tx: &mut Transaction<'_, MySql>,
    counters: &mut BrokerCounters,
    caller: &BrokerCaller,
    op: &BrokerMutation,
    now_ms: u64,
) -> Result<std::result::Result<BrokerResult, BrokerError>> {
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
            let owner_bytes: u64 = sqlx::query_scalar(
                "SELECT CAST(COALESCE(SUM(expected_bytes), 0) AS UNSIGNED)
                 FROM pm_broker_staged_version
                 WHERE ((kind = ? AND claimed = 0) OR (kind != ? AND committed = 0))
                   AND owner_key = ?",
            )
            .bind(StagingKind::TopicBindings as u8)
            .bind(StagingKind::TopicBindings as u8)
            .bind(req.owner_key.as_ref())
            .fetch_one(&mut **tx)
            .await?;
            if owner_bytes.saturating_add(req.expected_bytes) > MAX_STAGED_BYTES_PER_OWNER {
                return Ok(Err(BrokerError::Capacity {
                    message: "owner staging quota exceeded".into(),
                }));
            }
            let cluster_bytes: u64 = sqlx::query_scalar(
                "SELECT CAST(COALESCE(SUM(expected_bytes), 0) AS UNSIGNED)
                 FROM pm_broker_staged_version
                 WHERE (kind = ? AND claimed = 0) OR (kind != ? AND committed = 0)",
            )
            .bind(StagingKind::TopicBindings as u8)
            .bind(StagingKind::TopicBindings as u8)
            .fetch_one(&mut **tx)
            .await?;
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
                    if load_topic_by_id_tx(tx, tid, true).await?.is_some() {
                        return Ok(Err(BrokerError::Exists));
                    }
                } else {
                    let Some(rec) = load_topic_by_id_tx(tx, tid, true).await? else {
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

            sqlx::query(
                "INSERT INTO pm_broker_staged_version
                 (kind, owner_key, staged_version, base_version, expected_records, expected_bytes,
                  uploaded_records, uploaded_bytes, next_ordinal, created_at_ms, expires_at_ms,
                  committed, caller_broker_id, caller_incarnation_id, operation_id, is_create,
                  default_filter, claimed)
                 VALUES (?, ?, ?, ?, ?, ?, 0, 0, 0, ?, ?, 0, ?, ?, ?, ?, ?, 0)",
            )
            .bind(req.kind as u8)
            .bind(req.owner_key.as_ref())
            .bind(staged_version)
            .bind(req.base_version)
            .bind(req.expected_records)
            .bind(req.expected_bytes)
            .bind(now_ms)
            .bind(expires_at_ms)
            .bind(caller_bid)
            .bind(caller_inc)
            .bind(req.operation_id.map(|id| id.as_bytes().to_vec()))
            .bind(u8::from(req.is_create))
            .bind(req.default_filter.as_deref().map(str::as_bytes))
            .execute(&mut **tx)
            .await?;

            if let Some((tid, def_filter)) = topic_id_for_bindings {
                let bid = alloc_binding_id(counters);
                sqlx::query(
                    "INSERT INTO pm_broker_binding
                     (destination_type, destination_id, bindings_gen, topic_filter, binding_id, is_default)
                     VALUES (?, ?, ?, ?, ?, 1)",
                )
                .bind(BindingDestinationType::Stream as u8)
                .bind(tid.as_bytes().as_slice())
                .bind(staged_version)
                .bind(def_filter.as_bytes())
                .bind(bid)
                .execute(&mut **tx)
                .await?;
            }

            Ok(Ok(BrokerResult::BeginVersion(BeginVersionResult {
                staged_version,
            })))
        }
        BrokerMutation::PutPart(req) => {
            let row = sqlx::query(
                "SELECT expected_records, expected_bytes, uploaded_records, uploaded_bytes,
                        next_ordinal, expires_at_ms, committed, caller_broker_id,
                        caller_incarnation_id, default_filter, claimed
                 FROM pm_broker_staged_version
                 WHERE kind = ? AND owner_key = ? AND staged_version = ? FOR UPDATE",
            )
            .bind(req.kind as u8)
            .bind(req.owner_key.as_ref())
            .bind(req.staged_version)
            .fetch_optional(&mut **tx)
            .await?;
            let Some(row) = row else {
                return Ok(Err(BrokerError::NotFound));
            };
            let meta_bid: i32 = row.get("caller_broker_id");
            let meta_inc: u64 = row.get("caller_incarnation_id");
            if meta_bid != caller_bid || meta_inc != caller_inc {
                return Ok(Err(BrokerError::Fenced));
            }
            let committed = row.get::<i8, _>("committed") != 0;
            let claimed = row.get::<i8, _>("claimed") != 0;
            if committed || claimed {
                return Ok(Err(BrokerError::Conflict {
                    current_version: req.staged_version,
                }));
            }
            let expires_at_ms: u64 = row.get("expires_at_ms");
            if expires_at_ms <= now_ms {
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

            let expected_records: u32 = row.get("expected_records");
            let expected_bytes: u64 = row.get("expected_bytes");
            let uploaded_records: u32 = row.get("uploaded_records");
            let uploaded_bytes: u64 = row.get("uploaded_bytes");
            let next_ordinal: u32 = row.get("next_ordinal");
            let def_bytes: Option<Vec<u8>> = row.get("default_filter");
            let default_filter = def_bytes
                .and_then(|b| String::from_utf8(b).ok())
                .unwrap_or_default();

            if req.ordinal < next_ordinal {
                let existing: Option<(u32, Vec<u8>)> = sqlx::query_as(
                    "SELECT records_in_part, payload_sha256 FROM pm_broker_staged_part
                     WHERE kind = ? AND owner_key = ? AND staged_version = ? AND ordinal = ?",
                )
                .bind(req.kind as u8)
                .bind(req.owner_key.as_ref())
                .bind(req.staged_version)
                .bind(req.ordinal)
                .fetch_optional(&mut **tx)
                .await?;
                if let Some((rec_cnt, sha)) = existing {
                    if rec_cnt == req.records_in_part && sha.as_slice() == req.payload_sha256 {
                        return Ok(Ok(BrokerResult::PutPart(PutPartResult {
                            staged_version: req.staged_version,
                            next_ordinal,
                        })));
                    }
                    return Ok(Err(BrokerError::RequestMismatch));
                }
            }
            if req.ordinal != next_ordinal {
                return Ok(Err(BrokerError::Invalid {
                    message: format!(
                        "non-sequential part ordinal {}, expected {}",
                        req.ordinal, next_ordinal
                    ),
                }));
            }

            let part_logical_bytes: u64 = if req.kind == StagingKind::TopicBindings {
                req.filters.iter().map(|f| f.len() as u64).sum()
            } else {
                req.payload.len() as u64
            };
            let new_bytes = uploaded_bytes.saturating_add(part_logical_bytes);
            let new_records = uploaded_records.saturating_add(req.records_in_part);
            if new_bytes > expected_bytes || new_records > expected_records {
                return Ok(Err(BrokerError::Capacity {
                    message: "staged part exceeds declared expected_bytes/expected_records".into(),
                }));
            }

            if req.kind == StagingKind::TopicBindings {
                let Ok(tid) = Uuid::from_slice(&req.owner_key) else {
                    return Ok(Err(BrokerError::Invalid {
                        message: "corrupt TopicBindings owner_key".into(),
                    }));
                };
                let dest = BindingDestinationType::Stream as u8;
                let mut seen_in_part = HashSet::with_capacity(req.filters.len());
                for f in &req.filters {
                    if f == &default_filter {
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
                    let dup: Option<i32> = sqlx::query_scalar(
                        "SELECT 1 FROM pm_broker_binding
                         WHERE destination_type = ? AND destination_id = ?
                           AND bindings_gen = ? AND topic_filter = ?",
                    )
                    .bind(dest)
                    .bind(tid.as_bytes().as_slice())
                    .bind(req.staged_version)
                    .bind(f.as_bytes())
                    .fetch_optional(&mut **tx)
                    .await?;
                    if dup.is_some() {
                        return Ok(Err(BrokerError::Invalid {
                            message: format!("duplicate filter '{f}' across staged parts"),
                        }));
                    }
                }
                for f in &req.filters {
                    let bid = alloc_binding_id(counters);
                    sqlx::query(
                        "INSERT INTO pm_broker_binding
                         (destination_type, destination_id, bindings_gen, topic_filter, binding_id, is_default)
                         VALUES (?, ?, ?, ?, ?, 0)",
                    )
                    .bind(dest)
                    .bind(tid.as_bytes().as_slice())
                    .bind(req.staged_version)
                    .bind(f.as_bytes())
                    .bind(bid)
                    .execute(&mut **tx)
                    .await?;
                }
            }

            sqlx::query(
                "INSERT INTO pm_broker_staged_part
                 (kind, owner_key, staged_version, ordinal, records_in_part, payload_sha256, payload)
                 VALUES (?, ?, ?, ?, ?, ?, ?)",
            )
            .bind(req.kind as u8)
            .bind(req.owner_key.as_ref())
            .bind(req.staged_version)
            .bind(req.ordinal)
            .bind(req.records_in_part)
            .bind(req.payload_sha256.as_slice())
            .bind(part_bytes.as_slice())
            .execute(&mut **tx)
            .await?;

            let new_next = next_ordinal + 1;
            sqlx::query(
                "UPDATE pm_broker_staged_version
                 SET uploaded_records = ?, uploaded_bytes = ?, next_ordinal = ?
                 WHERE kind = ? AND owner_key = ? AND staged_version = ?",
            )
            .bind(new_records)
            .bind(new_bytes)
            .bind(new_next)
            .bind(req.kind as u8)
            .bind(req.owner_key.as_ref())
            .bind(req.staged_version)
            .execute(&mut **tx)
            .await?;

            Ok(Ok(BrokerResult::PutPart(PutPartResult {
                staged_version: req.staged_version,
                next_ordinal: new_next,
            })))
        }
        BrokerMutation::CommitVersion(req) => {
            let row = sqlx::query(
                "SELECT base_version, expected_records, expected_bytes, uploaded_records,
                        uploaded_bytes, next_ordinal, expires_at_ms, committed,
                        caller_broker_id, caller_incarnation_id, default_filter, claimed
                 FROM pm_broker_staged_version
                 WHERE kind = ? AND owner_key = ? AND staged_version = ? FOR UPDATE",
            )
            .bind(req.kind as u8)
            .bind(req.owner_key.as_ref())
            .bind(req.staged_version)
            .fetch_optional(&mut **tx)
            .await?;
            let Some(row) = row else {
                return Ok(Err(BrokerError::NotFound));
            };
            let meta_bid: i32 = row.get("caller_broker_id");
            let meta_inc: u64 = row.get("caller_incarnation_id");
            if meta_bid != caller_bid || meta_inc != caller_inc {
                return Ok(Err(BrokerError::Fenced));
            }
            let claimed = row.get::<i8, _>("claimed") != 0;
            if claimed {
                return Ok(Err(BrokerError::Conflict {
                    current_version: req.staged_version,
                }));
            }
            let committed = row.get::<i8, _>("committed") != 0;
            if committed {
                return Ok(Ok(BrokerResult::CommitVersion(CommitVersionResult {
                    committed_version: req.staged_version,
                })));
            }
            let expires_at_ms: u64 = row.get("expires_at_ms");
            if expires_at_ms <= now_ms {
                return Ok(Err(BrokerError::Expired));
            }
            let base_version: u64 = row.get("base_version");
            if base_version != req.base_version {
                return Ok(Err(BrokerError::Conflict {
                    current_version: base_version,
                }));
            }
            let expected_records: u32 = row.get("expected_records");
            let expected_bytes: u64 = row.get("expected_bytes");
            let uploaded_records: u32 = row.get("uploaded_records");
            let uploaded_bytes: u64 = row.get("uploaded_bytes");
            let next_ordinal: u32 = row.get("next_ordinal");
            if uploaded_bytes != expected_bytes || uploaded_records != expected_records {
                return Ok(Err(BrokerError::Invalid {
                    message: "staged upload incomplete".into(),
                }));
            }

            let parts: Vec<Vec<u8>> = sqlx::query_scalar(
                "SELECT payload FROM pm_broker_staged_part
                 WHERE kind = ? AND owner_key = ? AND staged_version = ?
                 ORDER BY ordinal ASC",
            )
            .bind(req.kind as u8)
            .bind(req.owner_key.as_ref())
            .bind(req.staged_version)
            .fetch_all(&mut **tx)
            .await?;
            if parts.len() != next_ordinal as usize {
                return Ok(Err(BrokerError::Invalid {
                    message: "missing staged part during finalize".into(),
                }));
            }
            let mut hasher = digest::Context::new(&digest::SHA256);
            for p in &parts {
                hasher.update(p);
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
                let Ok(tid) = Uuid::from_slice(&req.owner_key) else {
                    return Ok(Err(BrokerError::Invalid {
                        message: "corrupt TopicBindings owner_key".into(),
                    }));
                };
                let def_bytes: Option<Vec<u8>> = row.get("default_filter");
                let def_filter = def_bytes
                    .and_then(|b| String::from_utf8(b).ok())
                    .unwrap_or_default();
                let has_default: Option<i32> = sqlx::query_scalar(
                    "SELECT 1 FROM pm_broker_binding
                     WHERE destination_type = ? AND destination_id = ? AND bindings_gen = ?
                       AND topic_filter = ? AND is_default = 1",
                )
                .bind(BindingDestinationType::Stream as u8)
                .bind(tid.as_bytes().as_slice())
                .bind(req.staged_version)
                .bind(def_filter.as_bytes())
                .fetch_optional(&mut **tx)
                .await?;
                if has_default.is_none() {
                    return Ok(Err(BrokerError::Invalid {
                        message: "protected default binding missing at seal".into(),
                    }));
                }
            }

            sqlx::query(
                "UPDATE pm_broker_staged_version SET committed = 1
                 WHERE kind = ? AND owner_key = ? AND staged_version = ?",
            )
            .bind(req.kind as u8)
            .bind(req.owner_key.as_ref())
            .bind(req.staged_version)
            .execute(&mut **tx)
            .await?;

            Ok(Ok(BrokerResult::CommitVersion(CommitVersionResult {
                committed_version: req.staged_version,
            })))
        }
        BrokerMutation::AbortVersion(req) => {
            let existing: Option<(i8, i8, i32, u64)> = sqlx::query_as(
                "SELECT committed, claimed, caller_broker_id, caller_incarnation_id
                 FROM pm_broker_staged_version
                 WHERE kind = ? AND owner_key = ? AND staged_version = ? FOR UPDATE",
            )
            .bind(req.kind as u8)
            .bind(req.owner_key.as_ref())
            .bind(req.staged_version)
            .fetch_optional(&mut **tx)
            .await?;
            let Some((committed, claimed, meta_bid, meta_inc)) = existing else {
                return Ok(Ok(BrokerResult::Ack));
            };
            if meta_bid != caller_bid || meta_inc != caller_inc {
                return Ok(Err(BrokerError::Fenced));
            }
            if claimed != 0 || (req.kind != StagingKind::TopicBindings && committed != 0) {
                return Ok(Err(BrokerError::Conflict {
                    current_version: req.staged_version,
                }));
            }
            sqlx::query(
                "DELETE FROM pm_broker_staged_part
                 WHERE kind = ? AND owner_key = ? AND staged_version = ?",
            )
            .bind(req.kind as u8)
            .bind(req.owner_key.as_ref())
            .bind(req.staged_version)
            .execute(&mut **tx)
            .await?;
            sqlx::query(
                "DELETE FROM pm_broker_staged_version
                 WHERE kind = ? AND owner_key = ? AND staged_version = ?",
            )
            .bind(req.kind as u8)
            .bind(req.owner_key.as_ref())
            .bind(req.staged_version)
            .execute(&mut **tx)
            .await?;
            if req.kind == StagingKind::TopicBindings
                && let Ok(tid) = Uuid::from_slice(&req.owner_key)
            {
                delete_generation_bindings_tx(tx, tid, req.staged_version).await?;
            }
            Ok(Ok(BrokerResult::Ack))
        }
        _ => Ok(Err(BrokerError::Invalid {
            message: "unsupported staging mutation".into(),
        })),
    }
}
