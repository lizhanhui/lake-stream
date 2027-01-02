//! PS-KV adapter for incarnation-scoped MQTT route checkpoints (`mqtt_routes`, default TableId 2).
//!
//! Replaces PM-side route rows with bucket-barrier guarded PS-KV batches so routine MQTT
//! `SUBSCRIBE`/`UNSUBSCRIBE` churn never issues PM mutations.

use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

use aws_lc_rs::digest;
use bytes::{BufMut, Bytes, BytesMut};
use partition_client::broker::{BrokerPolicy, Peer};
use partition_client::{
    Condition, Error as KvError, Mutation, PageLimit, PartitionClient, Query, Scan, TableId,
};
use uuid::Uuid;

use crate::errors::{BrokerError, InternalSnafu, MetadataSnafu};
use crate::kv_guard::{
    DEFAULT_SCAN_PAGE_BYTES, GuardedTableSpec, OpenHeadOutcome, close_and_purge, ensure_open_head,
};

const ROUTE_NS: u16 = 1;
const KIND_ORDINARY: u8 = b'O';
const KIND_SHARED: u8 = b'S';
const HEAD_VERSION_V1: u8 = 1;
const HEAD_STATE_OPEN: u8 = 0;
const HEAD_STATE_CLOSED: u8 = 1;
const HEAD_BYTES_LEN: usize = 1 + 1 + 1 + 8 + 8 + 8; // 27 bytes

const MAX_KEYS_PER_FLUSH_BATCH: usize = 400;
const MAX_BYTES_PER_FLUSH_BATCH: usize = 700 * 1024;
const MAX_READ_RETRIES: usize = 4;

/// Absolute presence update for one ordinary MQTT filter.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct OrdinaryRouteDelta {
    pub filter: String,
    pub present: bool,
}

/// Absolute weight update for one `$share/{share_group}/{filter}` route (`0` deletes).
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct SharedRouteDelta {
    pub share_group: String,
    pub filter: String,
    pub local_members: u32,
}

/// Decoded PS-KV head row for one broker incarnation's route checkpoint.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct RouteHead {
    pub closed: bool,
    pub complete: bool,
    pub route_version: u64,
    pub checkpoint_seq: u64,
    pub target_seq: u64,
}

impl RouteHead {
    pub fn encode(&self) -> Bytes {
        let mut buf = BytesMut::with_capacity(HEAD_BYTES_LEN);
        buf.put_u8(HEAD_VERSION_V1);
        buf.put_u8(if self.closed {
            HEAD_STATE_CLOSED
        } else {
            HEAD_STATE_OPEN
        });
        buf.put_u8(u8::from(self.complete));
        buf.put_u64(self.route_version);
        buf.put_u64(self.checkpoint_seq);
        buf.put_u64(self.target_seq);
        buf.freeze()
    }

    pub fn decode(raw: &[u8]) -> Option<Self> {
        if raw.len() != HEAD_BYTES_LEN || raw[0] != HEAD_VERSION_V1 {
            return None;
        }
        let closed = match raw[1] {
            HEAD_STATE_OPEN => false,
            HEAD_STATE_CLOSED => true,
            _ => return None,
        };
        let complete = raw[2] != 0;
        let route_version = u64::from_be_bytes(raw[3..11].try_into().ok()?);
        let checkpoint_seq = u64::from_be_bytes(raw[11..19].try_into().ok()?);
        let target_seq = u64::from_be_bytes(raw[19..27].try_into().ok()?);
        Some(Self {
            closed,
            complete,
            route_version,
            checkpoint_seq,
            target_seq,
        })
    }

    fn is_closed_raw(raw: &[u8]) -> bool {
        Self::decode(raw).is_some_and(|h| h.closed)
    }

    fn make_closed_raw(raw: &[u8]) -> Bytes {
        let mut h = Self::decode(raw).unwrap_or(Self {
            closed: true,
            complete: false,
            route_version: 0,
            checkpoint_seq: 0,
            target_seq: 0,
        });
        h.closed = true;
        h.complete = false;
        h.route_version = h.route_version.saturating_add(1);
        h.encode()
    }
}

/// Complete, verified checkpoint snapshot read between two identical open complete heads.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct RouteCheckpointSnapshot {
    pub route_version: u64,
    pub checkpoint_seq: u64,
    pub ordinary: Vec<String>,
    pub shared: Vec<(String, String, u32)>,
}

/// Typed PS-KV adapter for `mqtt_routes`.
#[derive(Clone)]
pub struct RouteCheckpointStore {
    kv: PartitionClient,
    spec: GuardedTableSpec,
    fail_next_route_writes: Arc<AtomicUsize>,
    route_write_failures_injected: Arc<AtomicUsize>,
}

impl RouteCheckpointStore {
    pub fn new(kv: PartitionClient, policy: &BrokerPolicy) -> Self {
        Self {
            kv,
            spec: GuardedTableSpec {
                table: TableId(policy.mqtt_routes_table_id),
                namespace: ROUTE_NS,
                buckets: policy.mqtt_routes_buckets.max(1),
            },
            fail_next_route_writes: Arc::new(AtomicUsize::new(0)),
            route_write_failures_injected: Arc::new(AtomicUsize::new(0)),
        }
    }

    pub fn table_id(&self) -> TableId {
        self.spec.table
    }

    pub fn arm_fail_next_route_writes(&self, count: usize) {
        self.fail_next_route_writes.store(count, Ordering::Relaxed);
    }

    pub fn route_write_failures_injected(&self) -> usize {
        self.route_write_failures_injected.load(Ordering::Relaxed)
    }

    fn peer_identity(peer: Peer) -> [u8; 12] {
        let mut id = [0u8; 12];
        id[0..4].copy_from_slice(&peer.broker_id.to_be_bytes());
        id[4..12].copy_from_slice(&peer.incarnation_id.to_be_bytes());
        id
    }

    fn ordinary_suffix(filter: &str) -> [u8; 32] {
        digest::digest(&digest::SHA256, filter.as_bytes())
            .as_ref()
            .try_into()
            .expect("SHA-256 is 32 bytes")
    }

    fn shared_suffix(share_group: &str, filter: &str) -> [u8; 32] {
        let mut ctx = digest::Context::new(&digest::SHA256);
        ctx.update(&(share_group.len() as u32).to_be_bytes());
        ctx.update(share_group.as_bytes());
        ctx.update(&(filter.len() as u32).to_be_bytes());
        ctx.update(filter.as_bytes());
        ctx.finish()
            .as_ref()
            .try_into()
            .expect("SHA-256 is 32 bytes")
    }

    fn encode_shared_val(share_group: &str, filter: &str, local_members: u32) -> Bytes {
        let mut buf = BytesMut::with_capacity(6 + share_group.len() + filter.len());
        buf.put_u32(local_members);
        buf.put_u16(share_group.len().min(u16::MAX as usize) as u16);
        buf.extend_from_slice(share_group.as_bytes());
        buf.extend_from_slice(filter.as_bytes());
        buf.freeze()
    }

    fn decode_shared_val(raw: &[u8]) -> Option<(String, String, u32)> {
        if raw.len() < 6 {
            return None;
        }
        let local_members = u32::from_be_bytes(raw[0..4].try_into().ok()?);
        let sg_len = u16::from_be_bytes(raw[4..6].try_into().ok()?) as usize;
        if raw.len() < 6 + sg_len {
            return None;
        }
        let sg = std::str::from_utf8(&raw[6..6 + sg_len]).ok()?.to_owned();
        let filter = std::str::from_utf8(&raw[6 + sg_len..]).ok()?.to_owned();
        Some((sg, filter, local_members))
    }

    /// Flush one complete cut at inclusive owner sequence `cut_seq` to PS-KV under the peer's
    /// guarded open head. Splits oversized dirty sets into bounded batches, marking the head
    /// incomplete until the final batch advances `checkpoint_seq` to `cut_seq`.
    pub async fn flush_cut<F, Fut>(
        &self,
        peer: Peer,
        cut_seq: u64,
        ordinary: &[OrdinaryRouteDelta],
        shared: &[SharedRouteDelta],
        mut prove_pm_live: F,
    ) -> Result<u64, BrokerError>
    where
        F: FnMut() -> Fut,
        Fut: std::future::Future<Output = Result<bool, BrokerError>>,
    {
        if ordinary.is_empty() && shared.is_empty() {
            return Ok(0);
        }
        let mut prev = self.fail_next_route_writes.load(Ordering::Relaxed);
        while prev > 0 {
            match self.fail_next_route_writes.compare_exchange_weak(
                prev,
                prev - 1,
                Ordering::AcqRel,
                Ordering::Relaxed,
            ) {
                Ok(_) => {
                    self.route_write_failures_injected
                        .fetch_add(1, Ordering::Relaxed);
                    return InternalSnafu {
                        message: "injected PS-KV mqtt_routes write failure",
                    }
                    .fail();
                }
                Err(cur) => prev = cur,
            }
        }

        let id = Self::peer_identity(peer);
        let initial_head = RouteHead {
            closed: false,
            complete: true,
            route_version: 0,
            checkpoint_seq: 0,
            target_seq: 0,
        }
        .encode();
        let open_rec = match ensure_open_head(
            &self.kv,
            self.spec,
            &id,
            initial_head,
            RouteHead::is_closed_raw,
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
                message: format!("PS-KV mqtt_routes open_head failed: {e}"),
            }
            .build()
        })? {
            OpenHeadOutcome::Open(rec) => rec,
            OpenHeadOutcome::ProofDenied | OpenHeadOutcome::AlreadyClosed => {
                return InternalSnafu {
                    message: "peer incarnation fenced or closed before mqtt_routes flush",
                }
                .fail();
            }
        };

        // Build per-key mutations respecting exact-byte collision verification on digest keys.
        let mut data_ops: Vec<(Mutation, usize)> =
            Vec::with_capacity(ordinary.len() + shared.len());
        for o in ordinary {
            let suffix = Self::ordinary_suffix(&o.filter);
            let key = self.spec.data_key(&id, KIND_ORDINARY, &suffix);
            let est_bytes = key.row.len() + o.filter.len() + 64;
            let op = if o.present {
                Mutation::put(key, Bytes::copy_from_slice(o.filter.as_bytes()))
            } else {
                Mutation::delete(key)
            };
            data_ops.push((op, est_bytes));
        }
        for s in shared {
            let suffix = Self::shared_suffix(&s.share_group, &s.filter);
            let key = self.spec.data_key(&id, KIND_SHARED, &suffix);
            if s.local_members > 0 {
                let val = Self::encode_shared_val(&s.share_group, &s.filter, s.local_members);
                let est_bytes = key.row.len() + val.len() + 64;
                data_ops.push((Mutation::put(key, val), est_bytes));
            } else {
                let est_bytes = key.row.len() + 64;
                data_ops.push((Mutation::delete(key), est_bytes));
            }
        }

        // Partition mutations into WAL-bounded chunks.
        let mut batches: Vec<Vec<Mutation>> = Vec::new();
        let mut cur_batch = Vec::new();
        let mut cur_bytes = 0usize;
        for (op, est) in data_ops {
            if !cur_batch.is_empty()
                && (cur_batch.len() >= MAX_KEYS_PER_FLUSH_BATCH
                    || cur_bytes + est > MAX_BYTES_PER_FLUSH_BATCH)
            {
                batches.push(std::mem::take(&mut cur_batch));
                cur_bytes = 0;
            }
            cur_bytes += est;
            cur_batch.push(op);
        }
        if !cur_batch.is_empty() {
            batches.push(cur_batch);
        }

        let head_key = self.spec.head_key(&id);
        let mut cur_head_rev = open_rec.revision;
        let mut cur_head = RouteHead::decode(&open_rec.value).ok_or_else(|| {
            MetadataSnafu {
                message: "corrupt mqtt_routes head record",
            }
            .build()
        })?;

        let total_batches = batches.len();
        for (idx, mut batch) in batches.into_iter().enumerate() {
            let is_last = idx + 1 == total_batches;
            let mut next_head = cur_head;
            next_head.route_version = cur_head.route_version.saturating_add(1);
            next_head.target_seq = cut_seq.max(cur_head.target_seq);
            if is_last {
                next_head.complete = true;
                next_head.checkpoint_seq = cut_seq.max(cur_head.checkpoint_seq);
            } else {
                next_head.complete = false;
            }
            batch.push(
                Mutation::put(head_key.clone(), next_head.encode())
                    .when(Condition::Revision(cur_head_rev)),
            );
            let new_rev = self
                .kv
                .write_batch(Uuid::new_v4(), &batch)
                .await
                .map_err(|e| {
                    MetadataSnafu {
                        message: format!(
                            "PS-KV mqtt_routes batch {idx}/{total_batches} failed: {e}"
                        ),
                    }
                    .build()
                })?;
            cur_head_rev = new_rev;
            cur_head = next_head;
        }
        Ok(cur_head.route_version)
    }

    /// Read one complete, consistent route checkpoint snapshot for `peer` between two identical
    /// open complete heads. Returns `Ok(None)` if no open complete head exists yet.
    pub async fn read_routes(
        &self,
        peer: Peer,
    ) -> Result<Option<RouteCheckpointSnapshot>, BrokerError> {
        let id = Self::peer_identity(peer);
        let head_key = self.spec.head_key(&id);
        let partition = self.spec.partition_key(&id);

        for _ in 0..MAX_READ_RETRIES {
            let Some(head_before_rec) = self.kv.get(&head_key).await.map_err(|e| {
                MetadataSnafu {
                    message: format!("PS-KV mqtt_routes get head failed: {e}"),
                }
                .build()
            })?
            else {
                return Ok(None);
            };
            let Some(head_before) = RouteHead::decode(&head_before_rec.value) else {
                return MetadataSnafu {
                    message: "corrupt mqtt_routes head record",
                }
                .fail();
            };
            if head_before.closed || !head_before.complete {
                return Ok(None);
            }

            let mut ordinary = Vec::new();
            let mut shared = Vec::new();

            // Page ordinary routes.
            let ord_query = Query {
                table: self.spec.table,
                scan: Scan::Rows {
                    partition: partition.clone(),
                    prefix: self.spec.data_prefix(&id, KIND_ORDINARY),
                },
            };
            let mut cursor = None;
            loop {
                let page = self
                    .kv
                    .scan(
                        ord_query.clone(),
                        PageLimit {
                            items: 512,
                            bytes: DEFAULT_SCAN_PAGE_BYTES,
                        },
                        cursor,
                    )
                    .await
                    .map_err(|e| {
                        MetadataSnafu {
                            message: format!("PS-KV mqtt_routes scan ordinary failed: {e}"),
                        }
                        .build()
                    })?;
                for (_, rec) in page.rows {
                    if let Ok(f) = String::from_utf8(rec.value.to_vec()) {
                        ordinary.push(f);
                    }
                }
                cursor = page.next;
                if cursor.is_none() {
                    break;
                }
            }

            // Page shared routes.
            let shared_query = Query {
                table: self.spec.table,
                scan: Scan::Rows {
                    partition: partition.clone(),
                    prefix: self.spec.data_prefix(&id, KIND_SHARED),
                },
            };
            let mut cursor = None;
            loop {
                let page = self
                    .kv
                    .scan(
                        shared_query.clone(),
                        PageLimit {
                            items: 512,
                            bytes: DEFAULT_SCAN_PAGE_BYTES,
                        },
                        cursor,
                    )
                    .await
                    .map_err(|e| {
                        MetadataSnafu {
                            message: format!("PS-KV mqtt_routes scan shared failed: {e}"),
                        }
                        .build()
                    })?;
                for (_, rec) in page.rows {
                    if let Some((sg, f, m)) = Self::decode_shared_val(&rec.value)
                        && m > 0
                    {
                        shared.push((sg, f, m));
                    }
                }
                cursor = page.next;
                if cursor.is_none() {
                    break;
                }
            }

            // Re-read head: require identical open complete head revision and route_version.
            let Some(head_after_rec) = self.kv.get(&head_key).await.map_err(|e| {
                MetadataSnafu {
                    message: format!("PS-KV mqtt_routes re-read head failed: {e}"),
                }
                .build()
            })?
            else {
                return Ok(None);
            };
            if head_after_rec.revision == head_before_rec.revision
                && RouteHead::decode(&head_after_rec.value) == Some(head_before)
            {
                return Ok(Some(RouteCheckpointSnapshot {
                    route_version: head_before.route_version,
                    checkpoint_seq: head_before.checkpoint_seq,
                    ordinary,
                    shared,
                }));
            }
        }

        MetadataSnafu {
            message: "PS-KV mqtt_routes read_routes exhausted retries under concurrent flushes",
        }
        .fail()
    }

    /// Close the bucket barrier & head and purge all PS-KV route rows for a confirmed-dead peer.
    pub async fn cleanup_dead_peer(&self, peer: Peer) -> Result<(), BrokerError> {
        let id = Self::peer_identity(peer);
        close_and_purge(
            &self.kv,
            self.spec,
            &id,
            RouteHead::is_closed_raw,
            RouteHead::make_closed_raw,
        )
        .await
        .map_err(|e| {
            MetadataSnafu {
                message: format!("PS-KV mqtt_routes cleanup_dead_peer failed: {e}"),
            }
            .build()
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn route_head_and_shared_value_round_trip() {
        let h = RouteHead {
            closed: false,
            complete: true,
            route_version: 42,
            checkpoint_seq: 19,
            target_seq: 19,
        };
        let enc = h.encode();
        assert_eq!(RouteHead::decode(&enc), Some(h));
        assert!(!RouteHead::is_closed_raw(&enc));

        let closed = RouteHead::make_closed_raw(&enc);
        assert!(RouteHead::is_closed_raw(&closed));
        let dec_closed = RouteHead::decode(&closed).unwrap();
        assert!(dec_closed.closed && !dec_closed.complete);
        assert_eq!(dec_closed.route_version, 43);

        let sv = RouteCheckpointStore::encode_shared_val("workers", "jobs/+/run", 7);
        assert_eq!(
            RouteCheckpointStore::decode_shared_val(&sv),
            Some(("workers".into(), "jobs/+/run".into(), 7))
        );
    }
}
