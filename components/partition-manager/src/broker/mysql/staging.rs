//! MySQL executor for bounded multi-part version staging (`BeginVersion`, `PutPart`,
//! `CommitVersion`, `AbortVersion`, `ReadBlobChunk`).

use aws_lc_rs::digest;
use bytes::Bytes;
use partition_api::broker::{
    BeginVersionResult, BrokerError, BrokerMutation, BrokerResult, CommitVersionResult,
    MAX_BROKER_BLOB_CHUNK_BYTES, PutPartResult, ReadBlobChunkRequest, ReadBlobChunkResult,
};
use sqlx::{MySql, Row, Transaction};

use crate::Result;
use crate::broker::{
    BrokerCounters, MAX_STAGED_BYTES_CLUSTER, MAX_STAGED_BYTES_PER_OWNER,
    MAX_STAGED_BYTES_PER_UPLOAD, STAGED_UPLOAD_TTL_MS,
};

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
    op: &BrokerMutation,
    now_ms: u64,
) -> Result<std::result::Result<BrokerResult, BrokerError>> {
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
                 WHERE committed = 0 AND owner_key = ?",
            )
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
                 FROM pm_broker_staged_version WHERE committed = 0",
            )
            .fetch_one(&mut **tx)
            .await?;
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

            sqlx::query(
                "INSERT INTO pm_broker_staged_version
                 (kind, owner_key, staged_version, base_version, expected_records, expected_bytes,
                  uploaded_records, uploaded_bytes, next_ordinal, created_at_ms, expires_at_ms, committed)
                 VALUES (?, ?, ?, ?, ?, ?, 0, 0, 0, ?, ?, 0)",
            )
            .bind(req.kind as u8)
            .bind(req.owner_key.as_ref())
            .bind(staged_version)
            .bind(req.base_version)
            .bind(req.expected_records)
            .bind(req.expected_bytes)
            .bind(now_ms)
            .bind(expires_at_ms)
            .execute(&mut **tx)
            .await?;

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
            let row = sqlx::query(
                "SELECT expected_records, expected_bytes, uploaded_records, uploaded_bytes,
                        next_ordinal, expires_at_ms, committed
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
            let committed = row.get::<i8, _>("committed") != 0;
            if committed {
                return Ok(Err(BrokerError::Conflict {
                    current_version: req.staged_version,
                }));
            }
            let expires_at_ms: u64 = row.get("expires_at_ms");
            if expires_at_ms <= now_ms {
                return Ok(Err(BrokerError::Expired));
            }
            let next_ordinal: u32 = row.get("next_ordinal");
            if req.ordinal < next_ordinal {
                let existing = sqlx::query(
                    "SELECT records_in_part, payload_sha256, payload FROM pm_broker_staged_part
                     WHERE kind = ? AND owner_key = ? AND staged_version = ? AND ordinal = ?",
                )
                .bind(req.kind as u8)
                .bind(req.owner_key.as_ref())
                .bind(req.staged_version)
                .bind(req.ordinal)
                .fetch_optional(&mut **tx)
                .await?;
                let Some(existing) = existing else {
                    return Ok(Err(BrokerError::Invalid {
                        message: "missing prior staged part".into(),
                    }));
                };
                let ex_recs: u32 = existing.get("records_in_part");
                let ex_sha: Vec<u8> = existing.get("payload_sha256");
                let ex_payload: Vec<u8> = existing.get("payload");
                if ex_recs == req.records_in_part
                    && ex_sha.as_slice() == req.payload_sha256.as_slice()
                    && ex_payload.as_slice() == req.payload.as_ref()
                {
                    return Ok(Ok(BrokerResult::PutPart(PutPartResult {
                        staged_version: req.staged_version,
                        next_ordinal,
                    })));
                }
                return Ok(Err(BrokerError::Conflict {
                    current_version: next_ordinal as u64,
                }));
            }
            if req.ordinal > next_ordinal {
                return Ok(Err(BrokerError::Invalid {
                    message: format!(
                        "non-sequential staged part ordinal {} (expected {})",
                        req.ordinal, next_ordinal
                    ),
                }));
            }
            let expected_records: u32 = row.get("expected_records");
            let expected_bytes: u64 = row.get("expected_bytes");
            let uploaded_records: u32 = row.get("uploaded_records");
            let uploaded_bytes: u64 = row.get("uploaded_bytes");
            let new_bytes = uploaded_bytes.saturating_add(req.payload.len() as u64);
            let new_records = uploaded_records.saturating_add(req.records_in_part);
            if new_bytes > expected_bytes || new_records > expected_records {
                return Ok(Err(BrokerError::Invalid {
                    message: "staged part exceeds declared expected_bytes or expected_records"
                        .into(),
                }));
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
            .bind(req.payload.as_ref())
            .execute(&mut **tx)
            .await?;

            let next_ord = next_ordinal + 1;
            sqlx::query(
                "UPDATE pm_broker_staged_version
                 SET uploaded_records = ?, uploaded_bytes = ?, next_ordinal = ?
                 WHERE kind = ? AND owner_key = ? AND staged_version = ?",
            )
            .bind(new_records)
            .bind(new_bytes)
            .bind(next_ord)
            .bind(req.kind as u8)
            .bind(req.owner_key.as_ref())
            .bind(req.staged_version)
            .execute(&mut **tx)
            .await?;

            Ok(Ok(BrokerResult::PutPart(PutPartResult {
                staged_version: req.staged_version,
                next_ordinal: next_ord,
            })))
        }
        BrokerMutation::CommitVersion(req) => {
            let row = sqlx::query(
                "SELECT base_version, expected_records, expected_bytes, uploaded_records,
                        uploaded_bytes, next_ordinal, expires_at_ms, committed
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
            if row.get::<i8, _>("committed") != 0 {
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
            if uploaded_bytes != expected_bytes || uploaded_records != expected_records {
                return Ok(Err(BrokerError::Invalid {
                    message: "staged upload incomplete".into(),
                }));
            }
            let parts: Vec<(u32, Vec<u8>)> = sqlx::query_as(
                "SELECT ordinal, payload FROM pm_broker_staged_part
                 WHERE kind = ? AND owner_key = ? AND staged_version = ?
                 ORDER BY ordinal ASC",
            )
            .bind(req.kind as u8)
            .bind(req.owner_key.as_ref())
            .bind(req.staged_version)
            .fetch_all(&mut **tx)
            .await?;
            let next_ordinal: u32 = row.get("next_ordinal");
            if parts.len() != next_ordinal as usize {
                return Ok(Err(BrokerError::Invalid {
                    message: "missing staged parts during finalize".into(),
                }));
            }
            let mut hasher = digest::Context::new(&digest::SHA256);
            for (idx, (ord, payload)) in parts.iter().enumerate() {
                if *ord != idx as u32 {
                    return Ok(Err(BrokerError::Invalid {
                        message: "gap in staged part ordinals".into(),
                    }));
                }
                hasher.update(payload);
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
            let committed: Option<i8> = sqlx::query_scalar(
                "SELECT committed FROM pm_broker_staged_version
                 WHERE kind = ? AND owner_key = ? AND staged_version = ? FOR UPDATE",
            )
            .bind(req.kind as u8)
            .bind(req.owner_key.as_ref())
            .bind(req.staged_version)
            .fetch_optional(&mut **tx)
            .await?;
            let Some(c) = committed else {
                return Ok(Ok(BrokerResult::Ack));
            };
            if c != 0 {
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
            Ok(Ok(BrokerResult::Ack))
        }
        _ => Ok(Err(BrokerError::Invalid {
            message: "unsupported staging mutation".into(),
        })),
    }
}
