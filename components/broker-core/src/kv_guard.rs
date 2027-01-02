//! Shared bucket-barrier PS-KV lifecycle primitive for guarded broker offload adapters.
//!
//! Enforces §2 "PS-KV batch and lifecycle contract" over routed [`PartitionClient`]:
//! - Fixed persisted bucket count per table: `bucket = sha256(identity) % buckets`.
//! - Every identity inside a bucket shares one `(table, PartitionKey(ns, bucket_be))` atomic group
//!   with one permanent creation barrier row `b"B"`.
//! - **Open** uses read-only `Mutation::check(barrier, cond)` + `Mutation::put(head, ...).when(Absent)`
//!   after obtaining a fresh PM liveness/pending proof, avoiding write contention between unrelated
//!   concurrent opens in the same bucket.
//! - **Close & purge** atomically advances `Put(barrier)` and either marks `head` closed (or asserts
//!   `Check(head, Absent)` without creating a closed head), purges all identity data rows in bounded
//!   pages while checking the closed head revision, and deletes the closed head last. The barrier
//!   row is never deleted or reset.

use std::future::Future;

use aws_lc_rs::digest;
use bytes::{BufMut, Bytes, BytesMut};
use partition_client::{
    Condition, ConflictSnafu, Error, Key, Mutation, PageLimit, PartitionClient, PartitionKey,
    Query, Record, Scan, TableId, UnavailableSnafu,
};
use uuid::Uuid;

/// Maximum data rows deleted in one purge batch (leaving headroom for head Check + WAL frame cap).
pub const MAX_PURGE_KEYS_PER_BATCH: usize = 512;
/// Maximum bytes requested per PS-KV scan page.
pub const DEFAULT_SCAN_PAGE_BYTES: usize = 512 * 1024;
/// Maximum open/close CAS retries before surfacing a retryable error.
const MAX_GUARD_CAS_ATTEMPTS: usize = 16;

/// Table routing and bucketing parameters derived from PM's immutable `BrokerPolicy`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct GuardedTableSpec {
    pub table: TableId,
    pub namespace: u16,
    pub buckets: u32,
}

impl GuardedTableSpec {
    pub fn bucket_id(&self, identity: &[u8]) -> u32 {
        let hash = digest::digest(&digest::SHA256, identity);
        let prefix = u32::from_be_bytes(hash.as_ref()[0..4].try_into().unwrap());
        prefix % self.buckets.max(1)
    }

    pub fn partition_key(&self, identity: &[u8]) -> PartitionKey {
        let bucket = self.bucket_id(identity);
        PartitionKey::new(
            self.namespace,
            Bytes::copy_from_slice(&bucket.to_be_bytes()),
        )
    }

    pub fn barrier_key(&self, identity: &[u8]) -> Key {
        Key {
            table: self.table,
            partition: self.partition_key(identity),
            row: Bytes::from_static(b"B"),
        }
    }

    /// Key prefix for one logical identity inside its bucket: `[b'I', len_u16_be, identity...]`.
    fn identity_prefix(identity: &[u8]) -> BytesMut {
        assert!(identity.len() <= u16::MAX as usize, "identity too large");
        let mut buf = BytesMut::with_capacity(3 + identity.len() + 16);
        buf.put_u8(b'I');
        buf.put_u16(identity.len() as u16);
        buf.extend_from_slice(identity);
        buf
    }

    pub fn head_key(&self, identity: &[u8]) -> Key {
        let mut row = Self::identity_prefix(identity);
        row.put_u8(b'H');
        Key {
            table: self.table,
            partition: self.partition_key(identity),
            row: row.freeze(),
        }
    }

    pub fn data_prefix(&self, identity: &[u8], kind_tag: u8) -> Bytes {
        let mut row = Self::identity_prefix(identity);
        row.put_u8(b'D');
        row.put_u8(kind_tag);
        row.freeze()
    }

    pub fn all_data_prefix(&self, identity: &[u8]) -> Bytes {
        let mut row = Self::identity_prefix(identity);
        row.put_u8(b'D');
        row.freeze()
    }

    pub fn data_key(&self, identity: &[u8], kind_tag: u8, suffix: &[u8]) -> Key {
        let mut row = Self::identity_prefix(identity);
        row.put_u8(b'D');
        row.put_u8(kind_tag);
        row.extend_from_slice(suffix);
        Key {
            table: self.table,
            partition: self.partition_key(identity),
            row: row.freeze(),
        }
    }
}

/// Outcome of attempting to open an absent guarded head.
#[derive(Debug)]
pub enum OpenHeadOutcome {
    /// Head was freshly inserted at `revision`, or already existed at `record.revision`.
    Open(Record),
    /// Fresh PM proof denied opening (peer is dead or upload is no longer pending).
    ProofDenied,
    /// Head already exists and caller's predicate identified it as closed.
    AlreadyClosed,
}

/// Ensure an open head exists for `identity` under the bucket's permanent creation barrier.
///
/// Order enforced on every attempt:
/// 1. Read existing head; if present, return `Open` or `AlreadyClosed` via `is_closed`.
/// 2. Read barrier revision (or `Absent`).
/// 3. Obtain a fresh PM proof via `prove_pm_live()`.
/// 4. Atomically `Check(barrier, cond)` + `Put(head, initial_head).when(Absent)`.
///
/// On `Conflict`, loop from step 1 (always re-running `prove_pm_live`).
pub async fn ensure_open_head<F, Fut>(
    kv: &PartitionClient,
    spec: GuardedTableSpec,
    identity: &[u8],
    initial_head: Bytes,
    is_closed: impl Fn(&[u8]) -> bool,
    mut prove_pm_live: F,
) -> Result<OpenHeadOutcome, Error>
where
    F: FnMut() -> Fut,
    Fut: Future<Output = Result<bool, Error>>,
{
    let barrier_key = spec.barrier_key(identity);
    let head_key = spec.head_key(identity);

    for _ in 0..MAX_GUARD_CAS_ATTEMPTS {
        if let Some(existing) = kv.get(&head_key).await? {
            if is_closed(&existing.value) {
                return Ok(OpenHeadOutcome::AlreadyClosed);
            }
            return Ok(OpenHeadOutcome::Open(existing));
        }

        let barrier_cond = match kv.get(&barrier_key).await? {
            Some(rec) => Condition::Revision(rec.revision),
            None => Condition::Absent,
        };

        if !prove_pm_live().await? {
            return Ok(OpenHeadOutcome::ProofDenied);
        }

        let ops = [
            Mutation::check(barrier_key.clone(), barrier_cond),
            Mutation::put(head_key.clone(), initial_head.clone()).when(Condition::Absent),
        ];
        match kv.write_batch(Uuid::new_v4(), &ops).await {
            Ok(rev) => {
                return Ok(OpenHeadOutcome::Open(Record {
                    value: initial_head,
                    revision: rev,
                    expires_at_ms: None,
                }));
            }
            Err(Error::Conflict { .. }) => continue,
            Err(e) => return Err(e),
        }
    }

    UnavailableSnafu.fail()
}

/// Atomically advance the bucket's permanent creation barrier, close the head (if present),
/// purge all data rows for `identity` in bounded batches, and delete the closed head last.
///
/// Safe to resume after any crash or takeover; if the head was never created (or already purged),
/// still advances the barrier with `Check(head, Absent)` so delayed opens cannot resurrect it.
pub async fn close_and_purge(
    kv: &PartitionClient,
    spec: GuardedTableSpec,
    identity: &[u8],
    is_closed: impl Fn(&[u8]) -> bool,
    make_closed_head: impl Fn(&[u8]) -> Bytes,
) -> Result<(), Error> {
    let barrier_key = spec.barrier_key(identity);
    let head_key = spec.head_key(identity);

    // Phase 1: Advance barrier & ensure head is Closed (or confirmed Absent).
    let closed_rev = 'close: {
        for _ in 0..MAX_GUARD_CAS_ATTEMPTS {
            let barrier_rec = kv.get(&barrier_key).await?;
            let (barrier_cond, next_barrier_epoch) = match &barrier_rec {
                Some(r) => {
                    let prev = if r.value.len() == 8 {
                        u64::from_be_bytes(r.value[0..8].try_into().unwrap())
                    } else {
                        0
                    };
                    (Condition::Revision(r.revision), prev.saturating_add(1))
                }
                None => (Condition::Absent, 1u64),
            };
            let barrier_val = Bytes::copy_from_slice(&next_barrier_epoch.to_be_bytes());

            match kv.get(&head_key).await? {
                None => {
                    // Head is absent: advance barrier + assert head still absent; no closed head needed.
                    let ops = [
                        Mutation::put(barrier_key.clone(), barrier_val).when(barrier_cond),
                        Mutation::check(head_key.clone(), Condition::Absent),
                    ];
                    match kv.write_batch(Uuid::new_v4(), &ops).await {
                        Ok(_) => return Ok(()),
                        Err(Error::Conflict { .. }) => continue,
                        Err(e) => return Err(e),
                    }
                }
                Some(head) if is_closed(&head.value) => {
                    break 'close head.revision;
                }
                Some(head) => {
                    let closed_bytes = make_closed_head(&head.value);
                    let ops = [
                        Mutation::put(barrier_key.clone(), barrier_val).when(barrier_cond),
                        Mutation::put(head_key.clone(), closed_bytes)
                            .when(Condition::Revision(head.revision)),
                    ];
                    match kv.write_batch(Uuid::new_v4(), &ops).await {
                        Ok(rev) => break 'close rev,
                        Err(Error::Conflict { .. }) => continue,
                        Err(e) => return Err(e),
                    }
                }
            }
        }
        return UnavailableSnafu.fail();
    };

    // Phase 2: Purge all data rows belonging to `identity` in bounded batches while checking the
    // closed head's exact revision.
    let partition = spec.partition_key(identity);
    let data_prefix = spec.all_data_prefix(identity);
    loop {
        let query = Query {
            table: spec.table,
            scan: Scan::Rows {
                partition: partition.clone(),
                prefix: data_prefix.clone(),
            },
        };
        let page = kv
            .scan(
                query,
                PageLimit {
                    items: MAX_PURGE_KEYS_PER_BATCH,
                    bytes: DEFAULT_SCAN_PAGE_BYTES,
                },
                None,
            )
            .await?;
        if page.rows.is_empty() {
            break;
        }
        let mut ops = Vec::with_capacity(page.rows.len() + 1);
        ops.push(Mutation::check(
            head_key.clone(),
            Condition::Revision(closed_rev),
        ));
        for (key, _) in page.rows {
            ops.push(Mutation::delete(key));
        }
        match kv.write_batch(Uuid::new_v4(), &ops).await {
            Ok(_) => {}
            Err(Error::Conflict { .. }) => {
                // Another worker already deleted the closed head after completing purge.
                if kv.get(&head_key).await?.is_none() {
                    return Ok(());
                }
                return ConflictSnafu { index: 0usize }.fail();
            }
            Err(e) => return Err(e),
        }
    }

    // Phase 3: Delete the closed head last. Never delete the bucket barrier.
    match kv
        .write_batch(
            Uuid::new_v4(),
            &[Mutation::delete(head_key.clone()).when(Condition::Revision(closed_rev))],
        )
        .await
    {
        Ok(_) => Ok(()),
        Err(Error::Conflict { .. }) if kv.get(&head_key).await?.is_none() => Ok(()),
        Err(e) => Err(e),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn bucket_and_key_prefixes_isolate_identities_and_barrier() {
        let spec = GuardedTableSpec {
            table: TableId(2),
            namespace: 1,
            buckets: 256,
        };
        let id_a = b"peer:1:10";
        let id_b = b"peer:2:20";

        assert!(spec.bucket_id(id_a) < 256);
        assert_eq!(spec.bucket_id(id_a), spec.bucket_id(id_a));

        let head_a = spec.head_key(id_a);
        let barrier_a = spec.barrier_key(id_a);
        let data_a = spec.data_key(id_a, b'O', b"sensors/+/temp");
        let data_b = spec.data_key(id_b, b'O', b"sensors/+/temp");

        assert!(head_a.same_group(&barrier_a));
        assert!(head_a.same_group(&data_a));
        assert!(data_a.row.starts_with(&spec.data_prefix(id_a, b'O')));
        assert!(data_a.row.starts_with(&spec.all_data_prefix(id_a)));
        assert!(!head_a.row.starts_with(&spec.all_data_prefix(id_a)));
        assert!(!barrier_a.row.starts_with(&spec.all_data_prefix(id_a)));
        assert!(!data_b.row.starts_with(&spec.all_data_prefix(id_a)));
    }
}
