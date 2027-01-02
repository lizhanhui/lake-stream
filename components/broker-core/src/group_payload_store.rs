//! PS-KV adapter for offloaded Kafka consumer group member payloads (`kafka_group_payloads`,
//! default TableId 3).
//!
//! Stores immutable `<= 64 KiB` numbered chunks guarded by [`crate::kv_guard`] bucket barriers
//! so raw `subscription_meta` and `assignment` blobs never enter PM Raft commands, receipts,
//! or snapshots.

use aws_lc_rs::digest;
use bytes::{BufMut, Bytes, BytesMut};
use partition_client::broker::{
    BrokerPolicy, GROUP_PAYLOAD_FORMAT_V1, GroupMemberDescriptor, GroupPayloadManifest,
};
use partition_client::{
    Condition, Error as KvError, Mutation, PageLimit, PartitionClient, Query, Scan, TableId,
};
use uuid::Uuid;

use crate::errors::{BrokerError, InternalSnafu, MetadataSnafu};
use crate::kv_guard::{
    DEFAULT_SCAN_PAGE_BYTES, GuardedTableSpec, OpenHeadOutcome, close_and_purge, ensure_open_head,
};

const GROUP_PAYLOAD_NS: u16 = 1;
const KIND_CHUNK: u8 = b'C';
const HEAD_VERSION_V1: u8 = 1;
const HEAD_STATE_WRITING: u8 = 0;
const HEAD_STATE_SEALED: u8 = 1;
const HEAD_STATE_CLOSED: u8 = 2;
const HEAD_BYTES_LEN: usize = 1 + 1 + 1 + 8 + 4 + 32; // 47 bytes

/// Maximum chunk size per PS-KV row (64 KiB).
pub const GROUP_PAYLOAD_CHUNK_BYTES: usize = 64 * 1024;
/// Maximum chunks written in one PS-KV `write_batch` (`8 * 64 KiB = 512 KiB <= 1 MiB` WAL limit).
const MAX_CHUNKS_PER_BATCH: usize = 8;

/// Input describing one Kafka consumer group member for payload packing.
pub struct PackMemberInput<'a> {
    pub member_id: &'a str,
    pub group_instance_id: Option<&'a str>,
    pub client_id: &'a str,
    pub client_host: &'a str,
    pub session_timeout_ms: i32,
    pub rebalance_timeout_ms: i32,
    pub subscription_meta: Option<&'a [u8]>,
    pub assignment: Option<&'a [u8]>,
}

/// Pack ordered member metadata/assignment bytes into one contiguous payload buffer and matching
/// [`GroupMemberDescriptor`] descriptors preserving `None` vs `Some(b"")` markers.
pub fn pack_member_payloads(
    members: &[PackMemberInput<'_>],
) -> Result<(Vec<GroupMemberDescriptor>, Vec<u8>), BrokerError> {
    let mut buf = Vec::new();
    let mut descriptors = Vec::with_capacity(members.len());
    for m in members {
        let (sub_meta_present, sub_meta_offset, sub_meta_len) = match m.subscription_meta {
            Some(bytes) => {
                let offset = buf.len() as u64;
                let len = u32::try_from(bytes.len()).map_err(|_| {
                    MetadataSnafu {
                        message: "subscription_meta exceeds u32::MAX",
                    }
                    .build()
                })?;
                buf.extend_from_slice(bytes);
                (true, offset, len)
            }
            None => (false, 0, 0),
        };
        let (assignment_present, assignment_offset, assignment_len) = match m.assignment {
            Some(bytes) => {
                let offset = buf.len() as u64;
                let len = u32::try_from(bytes.len()).map_err(|_| {
                    MetadataSnafu {
                        message: "assignment exceeds u32::MAX",
                    }
                    .build()
                })?;
                buf.extend_from_slice(bytes);
                (true, offset, len)
            }
            None => (false, 0, 0),
        };
        descriptors.push(GroupMemberDescriptor {
            member_id: m.member_id.to_owned(),
            group_instance_id: m.group_instance_id.map(str::to_owned),
            client_id: m.client_id.to_owned(),
            client_host: m.client_host.to_owned(),
            session_timeout_ms: m.session_timeout_ms,
            rebalance_timeout_ms: m.rebalance_timeout_ms,
            sub_meta_present,
            sub_meta_offset,
            sub_meta_len,
            assignment_present,
            assignment_offset,
            assignment_len,
        });
    }
    Ok((descriptors, buf))
}

/// Unpacked `(subscription_meta, assignment)` byte slices for one consumer group member.
pub type UnpackedMemberPayload = (Option<Bytes>, Option<Bytes>);

/// Slice verified `(subscription_meta, assignment)` payloads out of a reassembled buffer according
/// to `descriptors`.
pub fn unpack_member_payloads(
    descriptors: &[GroupMemberDescriptor],
    raw: &[u8],
) -> Result<Vec<UnpackedMemberPayload>, BrokerError> {
    let mut out = Vec::with_capacity(descriptors.len());
    for d in descriptors {
        let sub = if d.sub_meta_present {
            let start = usize::try_from(d.sub_meta_offset).map_err(|_| {
                MetadataSnafu {
                    message: "sub_meta_offset overflow",
                }
                .build()
            })?;
            let end = start.checked_add(d.sub_meta_len as usize).ok_or_else(|| {
                MetadataSnafu {
                    message: "sub_meta range overflow",
                }
                .build()
            })?;
            let slice = raw.get(start..end).ok_or_else(|| {
                MetadataSnafu {
                    message: format!(
                        "sub_meta slice {start}..{end} out of bounds for payload len {}",
                        raw.len()
                    ),
                }
                .build()
            })?;
            Some(Bytes::copy_from_slice(slice))
        } else {
            None
        };
        let assign = if d.assignment_present {
            let start = usize::try_from(d.assignment_offset).map_err(|_| {
                MetadataSnafu {
                    message: "assignment_offset overflow",
                }
                .build()
            })?;
            let end = start
                .checked_add(d.assignment_len as usize)
                .ok_or_else(|| {
                    MetadataSnafu {
                        message: "assignment range overflow",
                    }
                    .build()
                })?;
            let slice = raw.get(start..end).ok_or_else(|| {
                MetadataSnafu {
                    message: format!(
                        "assignment slice {start}..{end} out of bounds for payload len {}",
                        raw.len()
                    ),
                }
                .build()
            })?;
            Some(Bytes::copy_from_slice(slice))
        } else {
            None
        };
        out.push((sub, assign));
    }
    Ok(out)
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
struct PayloadHead {
    state: u8,
    format: u8,
    total_bytes: u64,
    chunk_count: u32,
    sha256: [u8; 32],
}

impl PayloadHead {
    fn encode(&self) -> Bytes {
        let mut buf = BytesMut::with_capacity(HEAD_BYTES_LEN);
        buf.put_u8(HEAD_VERSION_V1);
        buf.put_u8(self.state);
        buf.put_u8(self.format);
        buf.put_u64(self.total_bytes);
        buf.put_u32(self.chunk_count);
        buf.put_slice(&self.sha256);
        buf.freeze()
    }

    fn decode(raw: &[u8]) -> Option<Self> {
        if raw.len() != HEAD_BYTES_LEN || raw[0] != HEAD_VERSION_V1 {
            return None;
        }
        let state = raw[1];
        if state > HEAD_STATE_CLOSED {
            return None;
        }
        Some(Self {
            state,
            format: raw[2],
            total_bytes: u64::from_be_bytes(raw[3..11].try_into().ok()?),
            chunk_count: u32::from_be_bytes(raw[11..15].try_into().ok()?),
            sha256: raw[15..47].try_into().ok()?,
        })
    }

    fn is_closed_raw(raw: &[u8]) -> bool {
        Self::decode(raw).is_some_and(|h| h.state == HEAD_STATE_CLOSED)
    }

    fn make_closed_raw(raw: &[u8]) -> Bytes {
        let mut h = Self::decode(raw).unwrap_or(Self {
            state: HEAD_STATE_CLOSED,
            format: GROUP_PAYLOAD_FORMAT_V1,
            total_bytes: 0,
            chunk_count: 0,
            sha256: [0; 32],
        });
        h.state = HEAD_STATE_CLOSED;
        h.encode()
    }
}

/// Typed read error allowing callers to distinguish benign GC races (`NotFoundOrClosed`) from
/// current-version integrity corruption (`Corrupt`) or transient PS-KV unavailability.
#[derive(Debug)]
pub enum GroupPayloadReadError {
    NotFoundOrClosed,
    Corrupt(String),
    Transient(String),
}

/// Typed PS-KV adapter for `kafka_group_payloads`.
#[derive(Clone)]
pub struct GroupPayloadStore {
    kv: PartitionClient,
    spec: GuardedTableSpec,
}

impl GroupPayloadStore {
    pub fn new(kv: PartitionClient, policy: &BrokerPolicy) -> Self {
        Self {
            kv,
            spec: GuardedTableSpec {
                table: TableId(policy.kafka_group_payloads_table_id),
                namespace: GROUP_PAYLOAD_NS,
                buckets: policy.kafka_group_payloads_buckets.max(1),
            },
        }
    }

    pub fn table_id(&self) -> TableId {
        self.spec.table
    }

    /// Write `payload` as immutable `<= 64 KiB` numbered chunks under `upload_id` and seal the
    /// guarded head before returning its verified [`GroupPayloadManifest`].
    ///
    /// Callers MUST have already reserved `upload_id` via PM `BeginGroupUpload` and pass a fresh
    /// PM ownership/liveness proof closure in `prove_pm_live`.
    pub async fn write_payload<F, Fut>(
        &self,
        upload_id: Uuid,
        payload: &[u8],
        mut prove_pm_live: F,
    ) -> Result<GroupPayloadManifest, BrokerError>
    where
        F: FnMut() -> Fut,
        Fut: std::future::Future<Output = Result<bool, BrokerError>>,
    {
        if payload.is_empty() {
            return InternalSnafu {
                message: "write_payload requires non-empty payload bytes",
            }
            .fail();
        }
        let id = *upload_id.as_bytes();
        let sha256: [u8; 32] = digest::digest(&digest::SHA256, payload)
            .as_ref()
            .try_into()
            .expect("SHA-256 is 32 bytes");
        let total_bytes = payload.len() as u64;
        let chunk_count = payload.len().div_ceil(GROUP_PAYLOAD_CHUNK_BYTES) as u32;

        let initial_head = PayloadHead {
            state: HEAD_STATE_WRITING,
            format: GROUP_PAYLOAD_FORMAT_V1,
            total_bytes,
            chunk_count,
            sha256,
        }
        .encode();
        let open_rec = match ensure_open_head(
            &self.kv,
            self.spec,
            &id,
            initial_head,
            PayloadHead::is_closed_raw,
            || {
                let fut = prove_pm_live();
                async move {
                    fut.await.map_err(|e| KvError::Invalid {
                        reason: e.to_string(),
                        location: snafu::GenerateImplicitData::generate(),
                    })
                }
            },
        )
        .await
        .map_err(|e| {
            MetadataSnafu {
                message: format!("PS-KV kafka_group_payloads open_head failed: {e}"),
            }
            .build()
        })? {
            OpenHeadOutcome::Open(rec) => rec,
            OpenHeadOutcome::ProofDenied | OpenHeadOutcome::AlreadyClosed => {
                return InternalSnafu {
                    message: format!("upload {upload_id} fenced or already closed before write"),
                }
                .fail();
            }
        };

        let head_key = self.spec.head_key(&id);
        let mut cur_head_rev = open_rec.revision;
        let chunks: Vec<(u32, &[u8])> = payload
            .chunks(GROUP_PAYLOAD_CHUNK_BYTES)
            .enumerate()
            .map(|(i, c)| (i as u32, c))
            .collect();
        let total_batches = chunks.len().div_ceil(MAX_CHUNKS_PER_BATCH);

        for (batch_idx, group) in chunks.chunks(MAX_CHUNKS_PER_BATCH).enumerate() {
            let is_last = batch_idx + 1 == total_batches;
            let mut batch = Vec::with_capacity(group.len() + 1);
            for &(chunk_idx, slice) in group {
                let key = self
                    .spec
                    .data_key(&id, KIND_CHUNK, &chunk_idx.to_be_bytes());
                batch.push(Mutation::put(key, Bytes::copy_from_slice(slice)));
            }
            if is_last {
                let sealed_head = PayloadHead {
                    state: HEAD_STATE_SEALED,
                    format: GROUP_PAYLOAD_FORMAT_V1,
                    total_bytes,
                    chunk_count,
                    sha256,
                }
                .encode();
                batch.push(
                    Mutation::put(head_key.clone(), sealed_head)
                        .when(Condition::Revision(cur_head_rev)),
                );
            } else {
                batch.push(Mutation::check(
                    head_key.clone(),
                    Condition::Revision(cur_head_rev),
                ));
            }
            let new_rev = self
                .kv
                .write_batch(Uuid::new_v4(), &batch)
                .await
                .map_err(|e| {
                    MetadataSnafu {
                        message: format!(
                            "PS-KV kafka_group_payloads batch {batch_idx}/{total_batches} failed: {e}"
                        ),
                    }
                    .build()
                })?;
            if is_last {
                cur_head_rev = new_rev;
            }
        }
        let _ = cur_head_rev;

        Ok(GroupPayloadManifest {
            upload_id,
            format: GROUP_PAYLOAD_FORMAT_V1,
            total_bytes,
            chunk_count,
            sha256,
        })
    }

    /// Read and SHA-256 verify all chunks for `manifest`.
    pub async fn read_verified(
        &self,
        manifest: &GroupPayloadManifest,
    ) -> Result<Vec<u8>, GroupPayloadReadError> {
        if manifest.format != GROUP_PAYLOAD_FORMAT_V1 {
            return Err(GroupPayloadReadError::Corrupt(format!(
                "unsupported payload format {}",
                manifest.format
            )));
        }
        let id = *manifest.upload_id.as_bytes();
        let head_key = self.spec.head_key(&id);
        let head_rec = self
            .kv
            .get(&head_key)
            .await
            .map_err(|e| GroupPayloadReadError::Transient(e.to_string()))?
            .ok_or(GroupPayloadReadError::NotFoundOrClosed)?;
        let head = PayloadHead::decode(&head_rec.value)
            .ok_or_else(|| GroupPayloadReadError::Corrupt("malformed payload head".into()))?;
        if head.state == HEAD_STATE_CLOSED {
            return Err(GroupPayloadReadError::NotFoundOrClosed);
        }
        if head.state != HEAD_STATE_SEALED
            || head.format != manifest.format
            || head.total_bytes != manifest.total_bytes
            || head.chunk_count != manifest.chunk_count
            || head.sha256 != manifest.sha256
        {
            return Err(GroupPayloadReadError::Corrupt(
                "payload head does not match PM manifest".into(),
            ));
        }

        let partition = self.spec.partition_key(&id);
        let prefix = self.spec.data_prefix(&id, KIND_CHUNK);
        let query = Query {
            table: self.spec.table,
            scan: Scan::Rows {
                partition,
                prefix: prefix.clone(),
            },
        };
        let mut expected_idx = 0u32;
        let mut out = Vec::with_capacity(manifest.total_bytes.min(16 * 1024 * 1024) as usize);
        let mut cursor = None;
        loop {
            let page = self
                .kv
                .scan(
                    query.clone(),
                    PageLimit {
                        items: 256,
                        bytes: DEFAULT_SCAN_PAGE_BYTES,
                    },
                    cursor,
                )
                .await
                .map_err(|e| GroupPayloadReadError::Transient(e.to_string()))?;
            for (row_key, rec) in page.rows {
                let Some(tail) = row_key.row.strip_prefix(prefix.as_ref()) else {
                    continue;
                };
                if tail.len() != 4 {
                    return Err(GroupPayloadReadError::Corrupt(
                        "unexpected chunk suffix length".into(),
                    ));
                }
                let idx = u32::from_be_bytes(tail.try_into().unwrap());
                if idx != expected_idx {
                    // Distinguish concurrent retirement purge from current-version corruption.
                    if self.is_head_missing_or_closed(&head_key).await? {
                        return Err(GroupPayloadReadError::NotFoundOrClosed);
                    }
                    return Err(GroupPayloadReadError::Corrupt(format!(
                        "missing chunk {expected_idx} (saw {idx}) for upload {}",
                        manifest.upload_id
                    )));
                }
                out.extend_from_slice(&rec.value);
                expected_idx = expected_idx.saturating_add(1);
            }
            cursor = page.next;
            if cursor.is_none() {
                break;
            }
        }

        if expected_idx != manifest.chunk_count {
            if self.is_head_missing_or_closed(&head_key).await? {
                return Err(GroupPayloadReadError::NotFoundOrClosed);
            }
            return Err(GroupPayloadReadError::Corrupt(format!(
                "expected {} chunk(s), found {} for upload {}",
                manifest.chunk_count, expected_idx, manifest.upload_id
            )));
        }
        if out.len() as u64 != manifest.total_bytes {
            return Err(GroupPayloadReadError::Corrupt(format!(
                "expected {} bytes, found {} for upload {}",
                manifest.total_bytes,
                out.len(),
                manifest.upload_id
            )));
        }
        let actual_sha: [u8; 32] = digest::digest(&digest::SHA256, &out)
            .as_ref()
            .try_into()
            .expect("SHA-256 is 32 bytes");
        if actual_sha != manifest.sha256 {
            return Err(GroupPayloadReadError::Corrupt(format!(
                "SHA-256 mismatch for upload {}",
                manifest.upload_id
            )));
        }
        Ok(out)
    }

    async fn is_head_missing_or_closed(
        &self,
        head_key: &partition_client::Key,
    ) -> Result<bool, GroupPayloadReadError> {
        let head = self
            .kv
            .get(head_key)
            .await
            .map_err(|e| GroupPayloadReadError::Transient(e.to_string()))?;
        Ok(match head {
            None => true,
            Some(rec) => PayloadHead::is_closed_raw(&rec.value),
        })
    }

    /// Close barrier & head and purge all chunks for a retired upload.
    pub async fn retire_upload(&self, upload_id: Uuid) -> Result<(), BrokerError> {
        let id = *upload_id.as_bytes();
        close_and_purge(
            &self.kv,
            self.spec,
            &id,
            PayloadHead::is_closed_raw,
            PayloadHead::make_closed_raw,
        )
        .await
        .map_err(|e| {
            MetadataSnafu {
                message: format!("PS-KV kafka_group_payloads retire_upload failed: {e}"),
            }
            .build()
        })
    }

    /// Test helper: overwrite chunk `chunk_idx` directly to verify SHA-256 fail-closed reads.
    pub async fn overwrite_chunk_raw(
        &self,
        upload_id: Uuid,
        chunk_idx: u32,
        bytes: Bytes,
    ) -> Result<(), BrokerError> {
        let id = *upload_id.as_bytes();
        let key = self
            .spec
            .data_key(&id, KIND_CHUNK, &chunk_idx.to_be_bytes());
        self.kv
            .write_batch(Uuid::new_v4(), &[Mutation::put(key, bytes)])
            .await
            .map(|_| ())
            .map_err(|e| {
                MetadataSnafu {
                    message: format!("overwrite_chunk_raw failed: {e}"),
                }
                .build()
            })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn pack_and_unpack_preserves_null_vs_empty_and_slices() {
        let inputs = vec![
            PackMemberInput {
                member_id: "m1",
                group_instance_id: Some("inst-1"),
                client_id: "c1",
                client_host: "10.0.0.1",
                session_timeout_ms: 30_000,
                rebalance_timeout_ms: 60_000,
                subscription_meta: Some(b"sub-1"),
                assignment: Some(b""),
            },
            PackMemberInput {
                member_id: "m2",
                group_instance_id: None,
                client_id: "c2",
                client_host: "10.0.0.2",
                session_timeout_ms: 30_000,
                rebalance_timeout_ms: 60_000,
                subscription_meta: None,
                assignment: Some(b"assign-2"),
            },
        ];
        let (descs, raw) = pack_member_payloads(&inputs).unwrap();
        assert_eq!(raw, b"sub-1assign-2");
        assert!(descs[0].sub_meta_present);
        assert_eq!((descs[0].sub_meta_offset, descs[0].sub_meta_len), (0, 5));
        assert!(descs[0].assignment_present);
        assert_eq!(
            (descs[0].assignment_offset, descs[0].assignment_len),
            (5, 0)
        );
        assert!(!descs[1].sub_meta_present);
        assert!(descs[1].assignment_present);
        assert_eq!(
            (descs[1].assignment_offset, descs[1].assignment_len),
            (5, 8)
        );

        let unpacked = unpack_member_payloads(&descs, &raw).unwrap();
        assert_eq!(
            unpacked[0],
            (Some(Bytes::from_static(b"sub-1")), Some(Bytes::new()))
        );
        assert_eq!(unpacked[1], (None, Some(Bytes::from_static(b"assign-2"))));
    }

    #[test]
    fn payload_head_roundtrip() {
        let h = PayloadHead {
            state: HEAD_STATE_SEALED,
            format: GROUP_PAYLOAD_FORMAT_V1,
            total_bytes: 123_456,
            chunk_count: 2,
            sha256: [0xAB; 32],
        };
        let encoded = h.encode();
        assert_eq!(encoded.len(), HEAD_BYTES_LEN);
        assert_eq!(PayloadHead::decode(&encoded), Some(h));
        assert!(!PayloadHead::is_closed_raw(&encoded));
        let closed = PayloadHead::make_closed_raw(&encoded);
        assert!(PayloadHead::is_closed_raw(&closed));
    }
}
