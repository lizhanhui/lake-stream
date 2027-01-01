//! Batched `NS_SESSION` inflight and inbound QoS 2 mutations (Phase 2 / P2.2).
//!
//! All child rows for one `ClientID` belong to a single `(TableId, NS_SESSION, client_id)`
//! atomic group, allowing pipelined `PUBREL`, `PUBLISH`, `PUBREC`, `PUBACK`, `PUBCOMP`, and
//! outbound delivery bursts to share one `Check(b"s", lease_rev)` and one WAL group commit.

use broker_core::errors::BrokerError;
use broker_core::record_batch::MqttRecordMetadata;
use bytes::Bytes;
use common::types::StreamId;
use partition_client::{Condition, Error as KvError, Mutation};
use uuid::Uuid;

use crate::retained::MAX_WAL_FRAME_BYTES;
use crate::store::{
    InflightIn, InflightOutWrite, InflightStep, Qos2BatchOutcome, Qos2InBatch, Qos2Stage,
};

use super::keys::{inflight_chunk_key, inflight_out_key, qos2_in_key, root_key};
use super::{
    InflightOutManifest, InflightPayloadStorage, MAX_SESSION_BATCH_OPS,
    SESSION_BATCH_TARGET_WAL_BYTES, SessionStore, check_size, encode_qos2_in,
    estimate_batch_wal_bytes,
};

impl SessionStore {
    /// Atomically apply a combined batch of inbound QoS 2 deletes (`PUBREL` / rollback),
    /// `Reserved` puts (`Condition::Absent`), and `Completed`/`Published` commits under a
    /// single `Check(b"s", lease_rev)` fence.
    ///
    /// Callers must ensure packet IDs across `deletes`, `reserves`, and `commits` are distinct.
    pub async fn apply_qos2_in_batch(
        &self,
        client_id: &str,
        generation: Uuid,
        lease_rev: u64,
        batch: &Qos2InBatch<'_>,
    ) -> Result<Qos2BatchOutcome, BrokerError> {
        let Qos2InBatch {
            session_epoch,
            deletes,
            reserves,
            commits,
        } = *batch;
        Self::validate_client_id(client_id)?;
        let total_ops = 1 + deletes.len() + reserves.len() + commits.len();
        if total_ops == 1 {
            return Ok(Qos2BatchOutcome::Committed(lease_rev));
        }
        let mut ops = Vec::with_capacity(total_ops);
        ops.push(Mutation::check(
            root_key(self.table, client_id),
            Condition::Revision(lease_rev),
        ));

        for &(pid, expected_rev) in deletes {
            let qkey = qos2_in_key(self.table, client_id, generation, pid);
            ops.push(Mutation::delete(qkey).when(Condition::Revision(expected_rev)));
        }

        if !reserves.is_empty() {
            let reserved = InflightIn {
                stream_id: StreamId(0),
                offset: 0,
                session_epoch,
                stage: Qos2Stage::Reserved,
                retain_intent: None,
            };
            let encoded = encode_qos2_in(&reserved)?;
            for &pid in reserves {
                let qkey = qos2_in_key(self.table, client_id, generation, pid);
                ops.push(Mutation::put(qkey, encoded.clone()).when(Condition::Absent));
            }
        }

        for commit in commits {
            let marker = InflightIn {
                stream_id: commit.stream_id,
                offset: commit.offset,
                session_epoch: commit.session_epoch,
                stage: commit.stage,
                retain_intent: commit.retain_intent,
            };
            let qkey = qos2_in_key(self.table, client_id, generation, commit.packet_id);
            ops.push(Mutation::put(qkey, encode_qos2_in(&marker)?));
        }

        match self.write_with_idempotent_retry(Uuid::new_v4(), &ops).await {
            Ok(rev) => Ok(Qos2BatchOutcome::Committed(rev)),
            Err(KvError::Conflict { index: 0, .. }) => Ok(Qos2BatchOutcome::EpochMismatch),
            Err(KvError::Conflict { .. }) => Ok(Qos2BatchOutcome::ConditionConflict),
            Err(e) => Err(e.into()),
        }
    }

    /// Persist a batch of outbound `InflightOut` records (`PublishSent` or `PubrelSent`),
    /// coalescing inline / `RecordRef` / known-chunk `PubrelSent` items into WAL-budgeted
    /// `write_batch`es under one `Check(b"s", lease_rev)` per flush.
    ///
    /// Returns `Ok(Some(chunk_counts))` (matching `items` order) or `Ok(None)` on `EpochMismatch`.
    pub async fn upsert_inflight_out_batch(
        &self,
        client_id: &str,
        generation: Uuid,
        lease_rev: u64,
        items: &[InflightOutWrite<'_>],
    ) -> Result<Option<(Vec<u32>, u64)>, BrokerError> {
        Self::validate_client_id(client_id)?;
        if items.is_empty() {
            return Ok(Some((Vec::new(), 0)));
        }
        let rkey = root_key(self.table, client_id);
        let mut results = vec![0u32; items.len()];
        let mut chunks_written_total = 0u64;
        let mut ops: Vec<Mutation> = vec![Mutation::check(
            rkey.clone(),
            Condition::Revision(lease_rev),
        )];

        for (idx, item) in items.iter().enumerate() {
            let item_ops =
                match self.build_single_batchable_inflight_ops(client_id, generation, item)? {
                    Some(built) => built,
                    None => {
                        // Flush any accumulated coalesced ops first to preserve order.
                        if ops.len() > 1 {
                            if !self.flush_fenced_ops(&ops).await? {
                                return Ok(None);
                            }
                            ops.truncate(1);
                        }
                        let (ok, chunks) = self
                            .upsert_inflight_out(client_id, generation, lease_rev, item)
                            .await?;
                        chunks_written_total += u64::from(chunks);
                        if !ok {
                            return Ok(None);
                        }
                        results[idx] = chunks;
                        continue;
                    }
                };

            let prev_len = ops.len();
            if prev_len > 1 && prev_len + item_ops.len() > MAX_SESSION_BATCH_OPS {
                if !self.flush_fenced_ops(&ops).await? {
                    return Ok(None);
                }
                ops.truncate(1);
            }
            let base_len = ops.len();
            ops.extend(item_ops);
            let wal_bytes = estimate_batch_wal_bytes(&ops)?;
            if wal_bytes > SESSION_BATCH_TARGET_WAL_BYTES && base_len > 1 {
                let overflow: Vec<Mutation> = ops.drain(base_len..).collect();
                if !self.flush_fenced_ops(&ops).await? {
                    return Ok(None);
                }
                ops.truncate(1);
                ops.extend(overflow);
                check_size(estimate_batch_wal_bytes(&ops)?, MAX_WAL_FRAME_BYTES)?;
            } else {
                check_size(wal_bytes, MAX_WAL_FRAME_BYTES)?;
            }
            results[idx] = 0;
        }

        if ops.len() > 1 && !self.flush_fenced_ops(&ops).await? {
            return Ok(None);
        }
        Ok(Some((results, chunks_written_total)))
    }

    /// Delete multiple outbound `InflightOut` rows (and their known `K` chunks) in WAL-budgeted
    /// fenced `write_batch`es. Returns `Ok(false)` on `EpochMismatch`.
    pub async fn delete_inflight_out_batch(
        &self,
        client_id: &str,
        generation: Uuid,
        lease_rev: u64,
        items: &[(u16, u32)],
    ) -> Result<bool, BrokerError> {
        Self::validate_client_id(client_id)?;
        if items.is_empty() {
            return Ok(true);
        }
        let rkey = root_key(self.table, client_id);
        let mut ops: Vec<Mutation> = vec![Mutation::check(rkey, Condition::Revision(lease_rev))];
        for &(pid, chunk_count) in items {
            let needed = 1 + chunk_count as usize;
            if ops.len() > 1 && ops.len() + needed > MAX_SESSION_BATCH_OPS {
                if !self.flush_fenced_ops(&ops).await? {
                    return Ok(false);
                }
                ops.truncate(1);
            }
            ops.push(Mutation::delete(inflight_out_key(
                self.table, client_id, generation, pid,
            )));
            for cidx in 0..chunk_count {
                ops.push(Mutation::delete(inflight_chunk_key(
                    self.table, client_id, generation, pid, cidx,
                )));
            }
        }
        Ok(ops.len() <= 1 || self.flush_fenced_ops(&ops).await?)
    }

    fn build_single_batchable_inflight_ops(
        &self,
        client_id: &str,
        generation: Uuid,
        write: &InflightOutWrite<'_>,
    ) -> Result<Option<Vec<Mutation>>, BrokerError> {
        let InflightOutWrite {
            packet_id,
            inflight: rec,
            record_ref,
            known_chunks,
        } = *write;
        let ikey = inflight_out_key(self.table, client_id, generation, packet_id);
        if rec.step == InflightStep::PubrelSent {
            let Some(old_chunks) = known_chunks else {
                return Ok(None);
            };
            let manifest = InflightOutManifest {
                step: InflightStep::PubrelSent,
                qos: rec.qos,
                retain: rec.retain,
                stream_id: rec.stream_id,
                offset: rec.offset,
                topic: String::new(),
                metadata: MqttRecordMetadata::default(),
                sub_ids: Vec::new(),
                storage: InflightPayloadStorage::Inline(Bytes::new()),
            };
            let mut item_ops = Vec::with_capacity(1 + old_chunks as usize);
            item_ops.push(Mutation::put(ikey, manifest.encode()?));
            for cidx in 0..old_chunks {
                item_ops.push(Mutation::delete(inflight_chunk_key(
                    self.table, client_id, generation, packet_id, cidx,
                )));
            }
            return Ok(Some(item_ops));
        }

        let storage = match record_ref {
            Some(sr) => InflightPayloadStorage::RecordRef {
                stream_id: sr.stream_id,
                offset: sr.offset,
                total_payload_len: sr.payload_len,
            },
            None => InflightPayloadStorage::Inline(rec.payload.clone()),
        };
        let manifest = InflightOutManifest {
            step: rec.step,
            qos: rec.qos,
            retain: rec.retain,
            stream_id: rec.stream_id,
            offset: rec.offset,
            topic: rec.topic.clone(),
            metadata: rec.metadata.clone(),
            sub_ids: rec.sub_ids.clone(),
            storage,
        };
        let encoded = manifest.encode()?;
        let probe = [
            Mutation::check(root_key(self.table, client_id), Condition::Revision(1)),
            Mutation::put(ikey.clone(), encoded.clone()),
        ];
        if estimate_batch_wal_bytes(&probe)? > MAX_WAL_FRAME_BYTES {
            // Needs chunked K-row path.
            return Ok(None);
        }
        Ok(Some(vec![Mutation::put(ikey, encoded)]))
    }

    async fn flush_fenced_ops(&self, ops: &[Mutation]) -> Result<bool, BrokerError> {
        match self.write_with_idempotent_retry(Uuid::new_v4(), ops).await {
            Ok(_) => Ok(true),
            Err(KvError::Conflict { index: 0, .. }) => Ok(false),
            Err(e) => Err(e.into()),
        }
    }
}
