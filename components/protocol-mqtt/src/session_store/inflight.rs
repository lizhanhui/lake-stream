use broker_core::errors::{BrokerError, MessageTooLargeSnafu};
use broker_core::record_batch::MqttRecordMetadata;
use bytes::{BufMut, Bytes, BytesMut};
use common::types::StreamId;
use partition_client::{Condition, Error as KvError, Mutation, PageLimit};
use uuid::Uuid;

use crate::retained::{MAX_WAL_FRAME_BYTES, RetainedIntent};
use crate::store::{
    InflightIn, InflightOut, InflightOutWrite, InflightRecordRef, InflightStep, Qos2DeleteOutcome,
    Qos2InCommit, Qos2ReserveOutcome, Qos2Stage, Qos2UpdateOutcome, StoredInflightOut,
};

use super::keys::{
    gen_kind_row_range, inflight_chunk_key, inflight_chunk_row_range, inflight_out_key,
    parse_inflight_chunk_idx, parse_inflight_packet_id, parse_qos2_in_packet_id, qos2_in_key,
    root_key,
};
use super::{
    INFLIGHT_CHUNK_BYTES, InflightChunkRecord, InflightOutManifest, InflightPayloadStorage,
    KIND_INFLIGHT, KIND_QOS2_IN, MAX_INFLIGHT_CHUNKS, SessionStore, corrupt, decode_qos2_in,
    encode_qos2_in, estimate_batch_wal_bytes, preflight_batch,
};

impl SessionStore {
    pub async fn list_inflight_out(
        &self,
        client_id: &str,
        generation: Uuid,
    ) -> Result<Vec<StoredInflightOut>, BrokerError> {
        let (start, end) = gen_kind_row_range(generation, KIND_INFLIGHT);
        let rows = self
            .scan_row_range_all(
                client_id,
                start,
                end,
                PageLimit {
                    items: 64,
                    bytes: 1024 * 1024,
                },
            )
            .await?;
        let mut out = Vec::with_capacity(rows.len());
        for (k, rec) in rows {
            let packet_id = parse_inflight_packet_id(&k.row, generation)?;
            let manifest = InflightOutManifest::decode(rec.value)?;
            let (payload, chunk_count, record_ref) = match manifest.storage {
                InflightPayloadStorage::Inline(bytes) => (bytes, 0, None),
                InflightPayloadStorage::Chunked {
                    inflight_nonce,
                    chunk_count,
                    total_payload_len,
                } => match self
                    .reassemble_inflight_chunks(
                        client_id,
                        generation,
                        packet_id,
                        inflight_nonce,
                        chunk_count,
                        total_payload_len,
                    )
                    .await
                {
                    Ok(bytes) => (bytes, chunk_count, None),
                    Err(err) => {
                        // Distinguish concurrent deletion/update of `I` (e.g. concurrent PUBACK)
                        // from genuine corruption by rechecking `I`'s revision.
                        let still_same = self
                            .client()?
                            .get(&k)
                            .await?
                            .is_some_and(|cur| cur.revision == rec.revision);
                        if !still_same {
                            continue;
                        }
                        return Err(err);
                    }
                },
                InflightPayloadStorage::RecordRef {
                    stream_id,
                    offset,
                    total_payload_len,
                } => (
                    Bytes::new(),
                    0,
                    Some(InflightRecordRef {
                        stream_id,
                        offset,
                        payload_len: total_payload_len,
                    }),
                ),
            };
            out.push(StoredInflightOut {
                packet_id,
                inflight: InflightOut {
                    step: manifest.step,
                    qos: manifest.qos,
                    retain: manifest.retain,
                    stream_id: manifest.stream_id,
                    offset: manifest.offset,
                    topic: manifest.topic,
                    metadata: manifest.metadata,
                    sub_ids: manifest.sub_ids,
                    payload,
                },
                chunk_count,
                record_ref,
            });
        }
        Ok(out)
    }

    async fn reassemble_inflight_chunks(
        &self,
        client_id: &str,
        generation: Uuid,
        packet_id: u16,
        expected_nonce: Uuid,
        chunk_count: u32,
        total_payload_len: u32,
    ) -> Result<Bytes, BrokerError> {
        let (start, end) = inflight_chunk_row_range(generation, packet_id);
        let rows = self
            .scan_row_range_all(
                client_id,
                start,
                end,
                PageLimit {
                    items: 16,
                    bytes: 2 * 1024 * 1024,
                },
            )
            .await?;
        let mut assembled = BytesMut::with_capacity(total_payload_len as usize);
        let mut matched = 0u32;
        for (k, rec) in rows {
            let idx = parse_inflight_chunk_idx(&k.row, generation, packet_id)?;
            let chunk = InflightChunkRecord::decode(rec.value)?;
            if chunk.inflight_nonce != expected_nonce {
                continue;
            }
            if idx != matched {
                return Err(corrupt("missing or non-contiguous InflightChunkRecord"));
            }
            assembled.put_slice(&chunk.chunk_bytes);
            matched += 1;
        }
        if matched != chunk_count || assembled.len() != total_payload_len as usize {
            return Err(corrupt("incomplete chunked InflightOut payload"));
        }
        Ok(assembled.freeze())
    }

    /// Persist or update an outbound QoS 1/2 `InflightOut` record fenced by `Check(b"s", lease_rev)`.
    /// Uses 1 inline batch when `<= MAX_WAL_FRAME_BYTES`, or writes `512 KiB` `K` chunks before
    /// committing the manifest `I`. `PubrelSent` strips payload/metadata and deletes any `K` chunks.
    /// When `known_chunks` is `Some(n)`, `PubrelSent` skips the KV GET probe for prior chunk count.
    pub async fn upsert_inflight_out(
        &self,
        client_id: &str,
        generation: Uuid,
        lease_rev: u64,
        write: &InflightOutWrite<'_>,
    ) -> Result<(bool, u32), BrokerError> {
        let InflightOutWrite {
            packet_id,
            inflight: rec,
            record_ref,
            known_chunks,
        } = *write;
        Self::validate_client_id(client_id)?;
        let rkey = root_key(self.table, client_id);
        let ikey = inflight_out_key(self.table, client_id, generation, packet_id);

        // If transitioning to `PubrelSent`, strip payload/metadata and delete any old chunks atomically.
        if rec.step == InflightStep::PubrelSent {
            let old_chunks = match known_chunks {
                Some(n) => n,
                None => {
                    self.existing_inflight_chunk_count(client_id, generation, packet_id)
                        .await?
                }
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
            let mut ops = Vec::with_capacity(2 + old_chunks as usize);
            ops.push(Mutation::check(rkey, Condition::Revision(lease_rev)));
            ops.push(Mutation::put(ikey, manifest.encode()?));
            for idx in 0..old_chunks {
                ops.push(Mutation::delete(inflight_chunk_key(
                    self.table, client_id, generation, packet_id, idx,
                )));
            }
            return match self.write_with_idempotent_retry(Uuid::new_v4(), &ops).await {
                Ok(_) => Ok((true, 0)),
                Err(KvError::Conflict { index: 0, .. }) => Ok((false, 0)),
                Err(e) => Err(e.into()),
            };
        }

        // Stream-reference fast path: avoid duplicating large payloads already durable in LakeStream.
        if let Some(sr) = record_ref {
            let ref_manifest = InflightOutManifest {
                step: rec.step,
                qos: rec.qos,
                retain: rec.retain,
                stream_id: rec.stream_id,
                offset: rec.offset,
                topic: rec.topic.clone(),
                metadata: rec.metadata.clone(),
                sub_ids: rec.sub_ids.clone(),
                storage: InflightPayloadStorage::RecordRef {
                    stream_id: sr.stream_id,
                    offset: sr.offset,
                    total_payload_len: sr.payload_len,
                },
            };
            let ref_ops = [
                Mutation::check(rkey.clone(), Condition::Revision(lease_rev)),
                Mutation::put(ikey.clone(), ref_manifest.encode()?),
            ];
            preflight_batch(&ref_ops)?;
            return match self
                .write_with_idempotent_retry(Uuid::new_v4(), &ref_ops)
                .await
            {
                Ok(_) => Ok((true, 0)),
                Err(KvError::Conflict { index: 0, .. }) => Ok((false, 0)),
                Err(e) => Err(e.into()),
            };
        }

        // Fast path: try inline 1-batch encoding.
        let inline_manifest = InflightOutManifest {
            step: rec.step,
            qos: rec.qos,
            retain: rec.retain,
            stream_id: rec.stream_id,
            offset: rec.offset,
            topic: rec.topic.clone(),
            metadata: rec.metadata.clone(),
            sub_ids: rec.sub_ids.clone(),
            storage: InflightPayloadStorage::Inline(rec.payload.clone()),
        };
        let encoded_inline = inline_manifest.encode()?;
        let inline_ops = [
            Mutation::check(rkey.clone(), Condition::Revision(lease_rev)),
            Mutation::put(ikey.clone(), encoded_inline),
        ];
        if estimate_batch_wal_bytes(&inline_ops)? <= MAX_WAL_FRAME_BYTES {
            return match self
                .write_with_idempotent_retry(Uuid::new_v4(), &inline_ops)
                .await
            {
                Ok(_) => Ok((true, 0)),
                Err(KvError::Conflict { index: 0, .. }) => Ok((false, 0)),
                Err(e) => Err(e.into()),
            };
        }

        // Chunked path for oversized payloads (`> ~980 KiB` up to `32 MiB` / 64 chunks).
        let total_payload_len = u32::try_from(rec.payload.len()).map_err(|_| {
            MessageTooLargeSnafu {
                actual_bytes: rec.payload.len(),
                max_bytes: INFLIGHT_CHUNK_BYTES * MAX_INFLIGHT_CHUNKS,
            }
            .build()
        })?;
        let chunks: Vec<Bytes> = if rec.payload.is_empty() {
            vec![Bytes::new()]
        } else {
            let mut v = Vec::new();
            let mut off = 0usize;
            while off < rec.payload.len() {
                let end = (off + INFLIGHT_CHUNK_BYTES).min(rec.payload.len());
                v.push(rec.payload.slice(off..end));
                off = end;
            }
            v
        };
        if chunks.len() > MAX_INFLIGHT_CHUNKS {
            return MessageTooLargeSnafu {
                actual_bytes: rec.payload.len(),
                max_bytes: INFLIGHT_CHUNK_BYTES * MAX_INFLIGHT_CHUNKS,
            }
            .fail();
        }

        let nonce = Uuid::new_v4();
        let manifest = InflightOutManifest {
            step: rec.step,
            qos: rec.qos,
            retain: rec.retain,
            stream_id: rec.stream_id,
            offset: rec.offset,
            topic: rec.topic.clone(),
            metadata: rec.metadata.clone(),
            sub_ids: rec.sub_ids.clone(),
            storage: InflightPayloadStorage::Chunked {
                inflight_nonce: nonce,
                chunk_count: chunks.len() as u32,
                total_payload_len,
            },
        };
        // Preflight manifest before writing any chunks (e.g. if metadata itself > 1 MiB).
        let manifest_ops = [
            Mutation::check(rkey.clone(), Condition::Revision(lease_rev)),
            Mutation::put(ikey, manifest.encode()?),
        ];
        preflight_batch(&manifest_ops)?;

        for (idx, chunk) in chunks.iter().enumerate() {
            let chunk_rec = InflightChunkRecord {
                inflight_nonce: nonce,
                chunk_bytes: chunk.clone(),
            };
            let chunk_ops = [
                Mutation::check(rkey.clone(), Condition::Revision(lease_rev)),
                Mutation::put(
                    inflight_chunk_key(self.table, client_id, generation, packet_id, idx as u32),
                    chunk_rec.encode()?,
                ),
            ];
            match self
                .write_with_idempotent_retry(Uuid::new_v4(), &chunk_ops)
                .await
            {
                Ok(_) => {}
                Err(KvError::Conflict { index: 0, .. }) => return Ok((false, idx as u32)),
                Err(e) => return Err(e.into()),
            }
        }
        match self
            .write_with_idempotent_retry(Uuid::new_v4(), &manifest_ops)
            .await
        {
            Ok(_) => Ok((true, chunks.len() as u32)),
            Err(KvError::Conflict { index: 0, .. }) => Ok((false, chunks.len() as u32)),
            Err(e) => Err(e.into()),
        }
    }

    async fn existing_inflight_chunk_count(
        &self,
        client_id: &str,
        generation: Uuid,
        packet_id: u16,
    ) -> Result<u32, BrokerError> {
        let Some(rec) = self
            .client()?
            .get(&inflight_out_key(
                self.table, client_id, generation, packet_id,
            ))
            .await?
        else {
            return Ok(0);
        };
        let manifest = InflightOutManifest::decode(rec.value)?;
        Ok(match manifest.storage {
            InflightPayloadStorage::Inline(_) | InflightPayloadStorage::RecordRef { .. } => 0,
            InflightPayloadStorage::Chunked { chunk_count, .. } => chunk_count,
        })
    }

    pub async fn delete_inflight_out(
        &self,
        client_id: &str,
        generation: Uuid,
        lease_rev: u64,
        packet_id: u16,
        known_chunks: Option<u32>,
    ) -> Result<bool, BrokerError> {
        Self::validate_client_id(client_id)?;
        let chunk_count = match known_chunks {
            Some(n) => n,
            None => {
                self.existing_inflight_chunk_count(client_id, generation, packet_id)
                    .await?
            }
        };
        let mut ops = Vec::with_capacity(2 + chunk_count as usize);
        ops.push(Mutation::check(
            root_key(self.table, client_id),
            Condition::Revision(lease_rev),
        ));
        ops.push(Mutation::delete(inflight_out_key(
            self.table, client_id, generation, packet_id,
        )));
        for idx in 0..chunk_count {
            ops.push(Mutation::delete(inflight_chunk_key(
                self.table, client_id, generation, packet_id, idx,
            )));
        }
        match self.write_with_idempotent_retry(Uuid::new_v4(), &ops).await {
            Ok(_) => Ok(true),
            Err(KvError::Conflict { index: 0, .. }) => Ok(false),
            Err(e) => Err(e.into()),
        }
    }

    pub async fn list_qos2_in(
        &self,
        client_id: &str,
        generation: Uuid,
    ) -> Result<Vec<(u16, InflightIn, u64)>, BrokerError> {
        let (start, end) = gen_kind_row_range(generation, KIND_QOS2_IN);
        let rows = self
            .scan_row_range_all(client_id, start, end, PageLimit::default())
            .await?;
        let mut out = Vec::with_capacity(rows.len());
        for (k, rec) in rows {
            let packet_id = parse_qos2_in_packet_id(&k.row, generation)?;
            let marker = decode_qos2_in(rec.value)?;
            out.push((packet_id, marker, rec.revision));
        }
        Ok(out)
    }

    pub async fn get_qos2_in(
        &self,
        client_id: &str,
        generation: Uuid,
        packet_id: u16,
    ) -> Result<Option<(InflightIn, u64)>, BrokerError> {
        Self::validate_client_id(client_id)?;
        let Some(rec) = self
            .client()?
            .get(&qos2_in_key(self.table, client_id, generation, packet_id))
            .await?
        else {
            return Ok(None);
        };
        Ok(Some((decode_qos2_in(rec.value)?, rec.revision)))
    }

    pub async fn reserve_qos2_in(
        &self,
        client_id: &str,
        generation: Uuid,
        lease_rev: u64,
        session_epoch: u64,
        packet_id: u16,
    ) -> Result<Qos2ReserveOutcome, BrokerError> {
        Self::validate_client_id(client_id)?;
        let qkey = qos2_in_key(self.table, client_id, generation, packet_id);
        let reserved = InflightIn {
            stream_id: StreamId(0),
            offset: 0,
            session_epoch,
            stage: Qos2Stage::Reserved,
            retain_intent: None,
        };
        let ops = [
            Mutation::check(
                root_key(self.table, client_id),
                Condition::Revision(lease_rev),
            ),
            Mutation::put(qkey, encode_qos2_in(&reserved)?).when(Condition::Absent),
        ];
        match self.write_with_idempotent_retry(Uuid::new_v4(), &ops).await {
            Ok(rev) => Ok(Qos2ReserveOutcome::Reserved(rev)),
            Err(KvError::Conflict { index: 0, .. }) => Ok(Qos2ReserveOutcome::EpochMismatch),
            Err(KvError::Conflict { index: 1, .. }) => {
                match self.get_qos2_in(client_id, generation, packet_id).await? {
                    Some((existing, rev)) => Ok(Qos2ReserveOutcome::AlreadyExists(existing, rev)),
                    None => Err(corrupt("QoS 2 marker disappeared after Absent conflict")),
                }
            }
            Err(e) => Err(e.into()),
        }
    }

    pub async fn commit_qos2_in(
        &self,
        client_id: &str,
        generation: Uuid,
        lease_rev: u64,
        commit: Qos2InCommit,
    ) -> Result<Option<u64>, BrokerError> {
        let Qos2InCommit {
            session_epoch,
            packet_id,
            stream_id,
            offset,
            stage,
            retain_intent,
        } = commit;
        Self::validate_client_id(client_id)?;
        let marker = InflightIn {
            stream_id,
            offset,
            session_epoch,
            stage,
            retain_intent,
        };
        let ops = [
            Mutation::check(
                root_key(self.table, client_id),
                Condition::Revision(lease_rev),
            ),
            Mutation::put(
                qos2_in_key(self.table, client_id, generation, packet_id),
                encode_qos2_in(&marker)?,
            ),
        ];
        match self.write_with_idempotent_retry(Uuid::new_v4(), &ops).await {
            Ok(rev) => Ok(Some(rev)),
            Err(KvError::Conflict { index: 0, .. }) => Ok(None),
            Err(e) => Err(e.into()),
        }
    }

    pub async fn complete_qos2_in(
        &self,
        client_id: &str,
        generation: Uuid,
        lease_rev: u64,
        packet_id: u16,
        known: Option<(InflightIn, u64)>,
    ) -> Result<Qos2UpdateOutcome, BrokerError> {
        Self::validate_client_id(client_id)?;
        let rkey = root_key(self.table, client_id);
        let qkey = qos2_in_key(self.table, client_id, generation, packet_id);

        if let Some((mut marker, q_rev)) = known {
            marker.stage = Qos2Stage::Completed;
            marker.retain_intent = None;
            let ops = [
                Mutation::check(rkey.clone(), Condition::Revision(lease_rev)),
                Mutation::put(qkey.clone(), encode_qos2_in(&marker)?)
                    .when(Condition::Revision(q_rev)),
            ];
            match self.write_with_idempotent_retry(Uuid::new_v4(), &ops).await {
                Ok(new_rev) => return Ok(Qos2UpdateOutcome::Updated(new_rev)),
                Err(KvError::Conflict { index: 0, .. }) => {
                    return Ok(Qos2UpdateOutcome::EpochMismatch);
                }
                Err(KvError::Conflict { index: 1, .. }) => {}
                Err(e) => return Err(e.into()),
            }
        }

        let Some((mut marker, q_rev)) = self.get_qos2_in(client_id, generation, packet_id).await?
        else {
            let live = self
                .get_root(client_id)
                .await?
                .is_some_and(|(_, rev)| rev == lease_rev);
            return Ok(if live {
                Qos2UpdateOutcome::NotFoundLive
            } else {
                Qos2UpdateOutcome::EpochMismatch
            });
        };
        if marker.stage == Qos2Stage::Completed && marker.retain_intent.is_none() {
            return Ok(Qos2UpdateOutcome::Updated(q_rev));
        }
        marker.stage = Qos2Stage::Completed;
        marker.retain_intent = None;
        let ops = [
            Mutation::check(rkey, Condition::Revision(lease_rev)),
            Mutation::put(qkey, encode_qos2_in(&marker)?).when(Condition::Revision(q_rev)),
        ];
        match self.write_with_idempotent_retry(Uuid::new_v4(), &ops).await {
            Ok(new_rev) => Ok(Qos2UpdateOutcome::Updated(new_rev)),
            Err(KvError::Conflict { index: 0, .. }) => Ok(Qos2UpdateOutcome::EpochMismatch),
            Err(KvError::Conflict { index: 1, .. }) => {
                // Concurrent update on same packet; re-check if already Completed.
                match self.get_qos2_in(client_id, generation, packet_id).await? {
                    Some((m, rev)) if m.stage == Qos2Stage::Completed => {
                        Ok(Qos2UpdateOutcome::Updated(rev))
                    }
                    _ => Ok(Qos2UpdateOutcome::EpochMismatch),
                }
            }
            Err(e) => Err(e.into()),
        }
    }

    pub async fn update_qos2_retain_intent(
        &self,
        client_id: &str,
        generation: Uuid,
        lease_rev: u64,
        packet_id: u16,
        retain_intent: RetainedIntent,
        known: Option<(InflightIn, u64)>,
    ) -> Result<Qos2UpdateOutcome, BrokerError> {
        Self::validate_client_id(client_id)?;
        let rkey = root_key(self.table, client_id);
        let qkey = qos2_in_key(self.table, client_id, generation, packet_id);

        if let Some((mut marker, q_rev)) = known {
            marker.retain_intent = Some(retain_intent);
            let ops = [
                Mutation::check(rkey.clone(), Condition::Revision(lease_rev)),
                Mutation::put(qkey.clone(), encode_qos2_in(&marker)?)
                    .when(Condition::Revision(q_rev)),
            ];
            match self.write_with_idempotent_retry(Uuid::new_v4(), &ops).await {
                Ok(new_rev) => return Ok(Qos2UpdateOutcome::Updated(new_rev)),
                Err(KvError::Conflict { index: 0, .. }) => {
                    return Ok(Qos2UpdateOutcome::EpochMismatch);
                }
                Err(KvError::Conflict { index: 1, .. }) => {}
                Err(e) => return Err(e.into()),
            }
        }

        let Some((mut marker, q_rev)) = self.get_qos2_in(client_id, generation, packet_id).await?
        else {
            let live = self
                .get_root(client_id)
                .await?
                .is_some_and(|(_, rev)| rev == lease_rev);
            return Ok(if live {
                Qos2UpdateOutcome::NotFoundLive
            } else {
                Qos2UpdateOutcome::EpochMismatch
            });
        };
        marker.retain_intent = Some(retain_intent);
        let ops = [
            Mutation::check(rkey, Condition::Revision(lease_rev)),
            Mutation::put(qkey, encode_qos2_in(&marker)?).when(Condition::Revision(q_rev)),
        ];
        match self.write_with_idempotent_retry(Uuid::new_v4(), &ops).await {
            Ok(new_rev) => Ok(Qos2UpdateOutcome::Updated(new_rev)),
            Err(KvError::Conflict { index: 0, .. }) => Ok(Qos2UpdateOutcome::EpochMismatch),
            Err(e) => Err(e.into()),
        }
    }

    pub async fn delete_qos2_in(
        &self,
        client_id: &str,
        generation: Uuid,
        lease_rev: u64,
        packet_id: u16,
        expected_rev: Option<u64>,
    ) -> Result<Qos2DeleteOutcome, BrokerError> {
        Self::validate_client_id(client_id)?;
        let rkey = root_key(self.table, client_id);
        let qkey = qos2_in_key(self.table, client_id, generation, packet_id);

        if let Some(q_rev) = expected_rev {
            let ops = [
                Mutation::check(rkey.clone(), Condition::Revision(lease_rev)),
                Mutation::delete(qkey.clone()).when(Condition::Revision(q_rev)),
            ];
            match self.write_with_idempotent_retry(Uuid::new_v4(), &ops).await {
                Ok(_) => return Ok(Qos2DeleteOutcome::Deleted),
                Err(KvError::Conflict { index: 0, .. }) => {
                    return Ok(Qos2DeleteOutcome::EpochMismatch);
                }
                Err(KvError::Conflict { index: 1, .. }) => {}
                Err(e) => return Err(e.into()),
            }
        }

        let Some((_, q_rev)) = self.get_qos2_in(client_id, generation, packet_id).await? else {
            let live = self
                .get_root(client_id)
                .await?
                .is_some_and(|(_, rev)| rev == lease_rev);
            return Ok(if live {
                Qos2DeleteOutcome::NotFound
            } else {
                Qos2DeleteOutcome::EpochMismatch
            });
        };
        let ops = [
            Mutation::check(rkey, Condition::Revision(lease_rev)),
            Mutation::delete(qkey).when(Condition::Revision(q_rev)),
        ];
        match self.write_with_idempotent_retry(Uuid::new_v4(), &ops).await {
            Ok(_) => Ok(Qos2DeleteOutcome::Deleted),
            Err(KvError::Conflict { index: 0, .. }) => Ok(Qos2DeleteOutcome::EpochMismatch),
            Err(KvError::Conflict { index: 1, .. }) => Ok(Qos2DeleteOutcome::NotFound),
            Err(e) => Err(e.into()),
        }
    }
}
