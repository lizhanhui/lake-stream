use std::collections::HashMap;

use broker_core::errors::BrokerError;
use common::types::StreamId;
use partition_client::{Condition, Error as KvError, Key, Mutation, PageLimit};
use uuid::Uuid;

use crate::retained::MAX_WAL_FRAME_BYTES;
use crate::store::{DurableSub, MAX_TOPIC_BYTES, SubscribeBatch};

use super::keys::{
    cursor_key, filter_floor_key, gen_kind_row_range, parse_cursor_stream_id,
    parse_subscription_filter, root_key, subscription_key,
};
use super::{
    CursorRecord, FilterFloorRecord, KIND_CURSOR, KIND_SUB, MAX_CURSOR_CONFLICT_RETRIES,
    MAX_SESSION_BATCH_OPS, SESSION_BATCH_TARGET_WAL_BYTES, SessionStore, check_size,
    decode_subscription, encode_subscription, estimate_batch_wal_bytes,
};

impl SessionStore {
    // -------------------------------------------------------------------------
    // Generation-scoped child-state operations (zero SQL, Check(b"s") fenced)
    // -------------------------------------------------------------------------

    pub async fn list_subscriptions(
        &self,
        client_id: &str,
        generation: Uuid,
    ) -> Result<Vec<(String, DurableSub)>, BrokerError> {
        let (start, end) = gen_kind_row_range(generation, KIND_SUB);
        let rows = self
            .scan_row_range_all(client_id, start, end, PageLimit::default())
            .await?;
        let mut subs = Vec::with_capacity(rows.len());
        for (k, rec) in rows {
            let filter = parse_subscription_filter(&k.row, generation)?;
            let sub = decode_subscription(rec.value)?;
            subs.push((filter, sub));
        }
        Ok(subs)
    }

    pub async fn persist_subscribe_batch(
        &self,
        client_id: &str,
        generation: Uuid,
        lease_rev: u64,
        batch: &SubscribeBatch<'_>,
    ) -> Result<bool, BrokerError> {
        let SubscribeBatch {
            subs,
            cursors,
            filter_floors,
            now_ms,
        } = *batch;
        Self::validate_client_id(client_id)?;
        if subs.is_empty() && cursors.is_empty() && filter_floors.is_empty() {
            return Ok(true);
        }
        let rkey = root_key(self.table, client_id);

        // 1. Write subscriptions in bounded fenced chunks.
        let mut sub_idx = 0usize;
        while sub_idx < subs.len() {
            let mut ops = vec![Mutation::check(
                rkey.clone(),
                Condition::Revision(lease_rev),
            )];
            while sub_idx < subs.len() && ops.len() < MAX_SESSION_BATCH_OPS {
                let (filter, sub) = &subs[sub_idx];
                check_size(filter.len(), MAX_TOPIC_BYTES)?;
                let m = Mutation::put(
                    subscription_key(self.table, client_id, generation, filter),
                    encode_subscription(sub)?,
                );
                ops.push(m);
                let wal_bytes = estimate_batch_wal_bytes(&ops)?;
                if wal_bytes > SESSION_BATCH_TARGET_WAL_BYTES && ops.len() > 2 {
                    ops.pop();
                    break;
                }
                check_size(wal_bytes, MAX_WAL_FRAME_BYTES)?;
                sub_idx += 1;
            }
            match self.write_with_idempotent_retry(Uuid::new_v4(), &ops).await {
                Ok(_) => {}
                Err(KvError::Conflict { index: 0, .. }) => return Ok(false),
                Err(e) => return Err(e.into()),
            }
        }

        // 2. Write monotonic initial cursors.
        if !cursors.is_empty()
            && !self
                .upsert_cursors_monotonic(client_id, generation, lease_rev, cursors, now_ms)
                .await?
        {
            return Ok(false);
        }

        // 3. Write monotonic filter floors (same CAS-max pattern as cursors).
        if !filter_floors.is_empty()
            && !self
                .upsert_filter_floors_monotonic(
                    client_id,
                    generation,
                    lease_rev,
                    filter_floors,
                    now_ms,
                )
                .await?
        {
            return Ok(false);
        }

        Ok(true)
    }

    pub async fn delete_subscriptions(
        &self,
        client_id: &str,
        generation: Uuid,
        lease_rev: u64,
        filters: &[String],
    ) -> Result<bool, BrokerError> {
        Self::validate_client_id(client_id)?;
        if filters.is_empty() {
            return Ok(true);
        }
        let rkey = root_key(self.table, client_id);
        let mut idx = 0usize;
        while idx < filters.len() {
            let mut ops = vec![Mutation::check(
                rkey.clone(),
                Condition::Revision(lease_rev),
            )];
            while idx < filters.len() && ops.len() < MAX_SESSION_BATCH_OPS {
                let f = &filters[idx];
                check_size(f.len(), MAX_TOPIC_BYTES)?;
                ops.push(Mutation::delete(subscription_key(
                    self.table, client_id, generation, f,
                )));
                let wal_bytes = estimate_batch_wal_bytes(&ops)?;
                if wal_bytes > SESSION_BATCH_TARGET_WAL_BYTES && ops.len() > 2 {
                    ops.pop();
                    break;
                }
                check_size(wal_bytes, MAX_WAL_FRAME_BYTES)?;
                idx += 1;
            }
            match self.write_with_idempotent_retry(Uuid::new_v4(), &ops).await {
                Ok(_) => {}
                Err(KvError::Conflict { index: 0, .. }) => return Ok(false),
                Err(e) => return Err(e.into()),
            }
        }
        Ok(true)
    }

    pub async fn list_cursors(
        &self,
        client_id: &str,
        generation: Uuid,
    ) -> Result<HashMap<StreamId, u64>, BrokerError> {
        let (start, end) = gen_kind_row_range(generation, KIND_CURSOR);
        let rows = self
            .scan_row_range_all(client_id, start, end, PageLimit::default())
            .await?;
        let mut cursors = HashMap::with_capacity(rows.len());
        for (k, rec) in rows {
            let sid = parse_cursor_stream_id(&k.row, generation)?;
            let parsed = CursorRecord::decode(rec.value)?;
            cursors.insert(sid, parsed.ack_offset);
        }
        Ok(cursors)
    }

    pub async fn has_cursor(
        &self,
        client_id: &str,
        generation: Uuid,
        stream_id: StreamId,
    ) -> Result<bool, BrokerError> {
        Self::validate_client_id(client_id)?;
        Ok(self
            .client()?
            .get(&cursor_key(self.table, client_id, generation, stream_id))
            .await?
            .is_some())
    }

    /// Monotonically advance `(stream_id, ack_offset)` rows fenced by `Check(b"s", lease_rev)`.
    /// Retries on child-row conflicts by merging `max(kv, local)` so reordered retries can never rewind.
    pub async fn upsert_cursors_monotonic(
        &self,
        client_id: &str,
        generation: Uuid,
        lease_rev: u64,
        updates: &[(StreamId, u64)],
        now_ms: u64,
    ) -> Result<bool, BrokerError> {
        Self::validate_client_id(client_id)?;
        if updates.is_empty() {
            return Ok(true);
        }
        let mut merged: HashMap<StreamId, u64> = HashMap::with_capacity(updates.len());
        for &(sid, off) in updates {
            merged
                .entry(sid)
                .and_modify(|cur| *cur = (*cur).max(off))
                .or_insert(off);
        }
        let items: Vec<(StreamId, u64)> = merged.into_iter().collect();
        let rkey = root_key(self.table, client_id);
        let kv = self.client()?;

        for chunk in items.chunks(256) {
            let keys: Vec<Key> = chunk
                .iter()
                .map(|&(sid, _)| cursor_key(self.table, client_id, generation, sid))
                .collect();
            for attempt in 0..MAX_CURSOR_CONFLICT_RETRIES {
                let existing = kv.multi_get(&keys).await?;
                let mut ops = Vec::with_capacity(1 + chunk.len());
                ops.push(Mutation::check(
                    rkey.clone(),
                    Condition::Revision(lease_rev),
                ));
                for ((&(_, target_off), key), cur) in chunk.iter().zip(&keys).zip(existing) {
                    match cur {
                        Some(rec) => {
                            let parsed = CursorRecord::decode(rec.value)?;
                            if target_off <= parsed.ack_offset {
                                continue;
                            }
                            let val = CursorRecord {
                                ack_offset: target_off,
                                updated_at_ms: now_ms,
                            }
                            .encode();
                            ops.push(
                                Mutation::put(key.clone(), val)
                                    .when(Condition::Revision(rec.revision)),
                            );
                        }
                        None => {
                            let val = CursorRecord {
                                ack_offset: target_off,
                                updated_at_ms: now_ms,
                            }
                            .encode();
                            ops.push(Mutation::put(key.clone(), val).when(Condition::Absent));
                        }
                    }
                }
                if ops.len() == 1 {
                    // Nothing to advance, still verify session ownership.
                    let live = self
                        .get_root(client_id)
                        .await?
                        .is_some_and(|(_, rev)| rev == lease_rev);
                    return Ok(live);
                }
                match self.write_with_idempotent_retry(Uuid::new_v4(), &ops).await {
                    Ok(_) => break,
                    Err(KvError::Conflict { index: 0, .. }) => return Ok(false),
                    Err(KvError::Conflict { .. }) if attempt + 1 < MAX_CURSOR_CONFLICT_RETRIES => {
                        continue;
                    }
                    Err(e) => return Err(e.into()),
                }
            }
        }
        Ok(true)
    }

    pub async fn get_filter_floor(
        &self,
        client_id: &str,
        generation: Uuid,
        topic_filter: &str,
        stream_id: StreamId,
    ) -> Result<Option<u64>, BrokerError> {
        Self::validate_client_id(client_id)?;
        let key = filter_floor_key(self.table, client_id, generation, topic_filter, stream_id)?;
        let Some(rec) = self.client()?.get(&key).await? else {
            return Ok(None);
        };
        Ok(Some(FilterFloorRecord::decode(rec.value)?.ack_offset))
    }

    async fn upsert_filter_floors_monotonic(
        &self,
        client_id: &str,
        generation: Uuid,
        lease_rev: u64,
        floors: &[(String, StreamId, u64)],
        now_ms: u64,
    ) -> Result<bool, BrokerError> {
        let mut merged: HashMap<(String, StreamId), u64> = HashMap::with_capacity(floors.len());
        for (filter, sid, off) in floors {
            merged
                .entry((filter.clone(), *sid))
                .and_modify(|cur| *cur = (*cur).max(*off))
                .or_insert(*off);
        }
        let items: Vec<((String, StreamId), u64)> = merged.into_iter().collect();
        let rkey = root_key(self.table, client_id);
        let kv = self.client()?;

        for chunk in items.chunks(128) {
            let mut keys = Vec::with_capacity(chunk.len());
            for ((filter, sid), _) in chunk {
                keys.push(filter_floor_key(
                    self.table, client_id, generation, filter, *sid,
                )?);
            }
            for attempt in 0..MAX_CURSOR_CONFLICT_RETRIES {
                let existing = kv.multi_get(&keys).await?;
                let mut ops = Vec::with_capacity(1 + chunk.len());
                ops.push(Mutation::check(
                    rkey.clone(),
                    Condition::Revision(lease_rev),
                ));
                for ((&(_, target_off), key), cur) in chunk.iter().zip(&keys).zip(existing) {
                    match cur {
                        Some(rec) => {
                            let parsed = FilterFloorRecord::decode(rec.value)?;
                            if target_off <= parsed.ack_offset {
                                continue;
                            }
                            let val = FilterFloorRecord {
                                ack_offset: target_off,
                                updated_at_ms: now_ms,
                            }
                            .encode();
                            ops.push(
                                Mutation::put(key.clone(), val)
                                    .when(Condition::Revision(rec.revision)),
                            );
                        }
                        None => {
                            let val = FilterFloorRecord {
                                ack_offset: target_off,
                                updated_at_ms: now_ms,
                            }
                            .encode();
                            ops.push(Mutation::put(key.clone(), val).when(Condition::Absent));
                        }
                    }
                }
                if ops.len() == 1 {
                    let live = self
                        .get_root(client_id)
                        .await?
                        .is_some_and(|(_, rev)| rev == lease_rev);
                    return Ok(live);
                }
                match self.write_with_idempotent_retry(Uuid::new_v4(), &ops).await {
                    Ok(_) => break,
                    Err(KvError::Conflict { index: 0, .. }) => return Ok(false),
                    Err(KvError::Conflict { .. }) if attempt + 1 < MAX_CURSOR_CONFLICT_RETRIES => {
                        continue;
                    }
                    Err(e) => return Err(e.into()),
                }
            }
        }
        Ok(true)
    }
}
