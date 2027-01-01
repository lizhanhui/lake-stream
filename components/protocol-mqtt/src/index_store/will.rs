//! M6c Will work and wake queue (`b"W"`, `b"T"`, `b"O"/w`) in `NS_INDEX = 6`.

use std::collections::HashSet;

use broker_core::errors::{BrokerError, InternalSnafu};
use bytes::{BufMut, Bytes, BytesMut};
use partition_client::{Condition, Error as KvError, Key, Mutation};
use uuid::Uuid;

use crate::client_hash::{
    INDEX_SHARD_COUNT, SHARD_PREFIX_LEN, index_shard, index_shard_prefix, parse_index_shard_prefix,
};
use crate::session_store::WillDecision;
use crate::store::MAX_CLIENT_ID_BYTES;
use crate::will::{STAGING_TIMEOUT_MS, WillWork, WillWorkPage, WorkState};

use super::codecs::{decode_will_work, encode_will_work};
use super::keys::{
    owner_staging_will_key, shard_tag_end, shard_tag_start, will_primary_key,
    will_primary_key_for_shard, will_wake_key,
};
use super::{IndexStore, MAX_CAS_RETRIES, TAG_WILL_PRIMARY, TAG_WILL_WAKE};

impl IndexStore {
    pub async fn reserve_will(
        &self,
        client_id: &str,
        will_id: Uuid,
        delay_secs: u32,
        now_ms: u64,
        owner_broker_id: Option<i32>,
        owner_incarnation_id: Option<u64>,
    ) -> Result<(), BrokerError> {
        if will_id.is_nil() || client_id.is_empty() || client_id.len() > MAX_CLIENT_ID_BYTES {
            return InternalSnafu {
                message: "invalid MQTT Will reservation",
            }
            .fail();
        }
        let kv = self.client()?;
        let wake = now_ms.saturating_add(STAGING_TIMEOUT_MS);
        let work = WillWork {
            will_id,
            client_id: client_id.to_owned(),
            session_epoch: None,
            state: WorkState::Staging,
            delay_secs,
            created_at_ms: now_ms,
            closed_at_ms: None,
            due_at_ms: None,
            next_wake_ms: Some(wake),
            retry_count: 0,
            work_version: 1,
            kv_revision: 0,
            owner_broker_id,
            owner_incarnation_id,
        };
        let pkey = will_primary_key(self.table, client_id, will_id);
        kv.write_batch(
            Uuid::new_v4(),
            &[Mutation::put(pkey, encode_will_work(&work)?).when(Condition::Absent)],
        )
        .await?;
        let wake_fut = kv.put(
            Uuid::new_v4(),
            will_wake_key(self.table, client_id, WorkState::Staging, wake, will_id),
            Bytes::new(),
        );
        if let (Some(b), Some(inc)) = (owner_broker_id, owner_incarnation_id) {
            let owner_fut = kv.put(
                Uuid::new_v4(),
                owner_staging_will_key(self.table, b, inc, client_id, will_id),
                Bytes::new(),
            );
            tokio::try_join!(wake_fut, owner_fut)?;
        } else {
            wake_fut.await?;
        }
        Ok(())
    }

    pub async fn load_will_work(
        &self,
        client_id: &str,
        will_id: Uuid,
    ) -> Result<Option<WillWork>, BrokerError> {
        let Some(rec) = self
            .client()?
            .get(&will_primary_key(self.table, client_id, will_id))
            .await?
        else {
            return Ok(None);
        };
        Ok(Some(decode_will_work(rec.value)?))
    }

    pub async fn existing_will_ids(
        &self,
        items: &[(String, Uuid)],
    ) -> Result<HashSet<Uuid>, BrokerError> {
        if items.is_empty() {
            return Ok(HashSet::new());
        }
        let kv = self.client()?;
        let mut present = HashSet::new();
        for chunk in items.chunks(512) {
            let keys: Vec<Key> = chunk
                .iter()
                .map(|(cid, id)| will_primary_key(self.table, cid, *id))
                .collect();
            let recs = kv.multi_get(&keys).await?;
            for ((_, id), rec) in chunk.iter().zip(recs) {
                if rec.is_some() {
                    present.insert(*id);
                }
            }
        }
        Ok(present)
    }

    /// Monotonically project an authoritative KV `WillDecision` forward into `NS_INDEX` (`b"W"` + `b"T"`).
    pub async fn sync_will_work_from_decision(
        &self,
        client_id: &str,
        will_id: Uuid,
        decision: WillDecision,
        kv_revision: u64,
        now_ms: u64,
    ) -> Result<(), BrokerError> {
        let kv = self.client()?;
        let pkey = will_primary_key(self.table, client_id, will_id);
        let (target_state, session_epoch, delay_secs, closed_at_ms, due_at_ms, next_wake_ms) =
            match decision {
                WillDecision::Armed {
                    session_epoch,
                    delay_secs,
                    ..
                } => (
                    WorkState::Armed,
                    Some(session_epoch),
                    delay_secs,
                    None,
                    None,
                    None,
                ),
                WillDecision::Waiting {
                    session_epoch,
                    delay_secs,
                    closed_at_ms,
                    due_at_ms,
                    ..
                } => (
                    WorkState::Waiting,
                    Some(session_epoch),
                    delay_secs,
                    Some(closed_at_ms),
                    Some(due_at_ms),
                    Some(due_at_ms),
                ),
                WillDecision::Ready {
                    session_epoch,
                    closed_at_ms,
                    due_at_ms,
                    ..
                } => (
                    WorkState::Ready,
                    Some(session_epoch),
                    0u32,
                    Some(closed_at_ms),
                    Some(due_at_ms),
                    Some(now_ms),
                ),
                WillDecision::Cancelled { session_epoch, .. } => (
                    WorkState::Cleanup,
                    Some(session_epoch),
                    0u32,
                    None,
                    None,
                    Some(now_ms),
                ),
                WillDecision::Aborted { .. } => {
                    (WorkState::Cleanup, None, 0u32, None, None, Some(now_ms))
                }
            };

        for attempt in 0..MAX_CAS_RETRIES {
            let (prev, next, cond) = match kv.get(&pkey).await? {
                Some(rec) => {
                    let cur = decode_will_work(rec.value)?;
                    if kv_revision < cur.kv_revision || target_state <= cur.state {
                        return Ok(());
                    }
                    let next = WillWork {
                        will_id,
                        client_id: cur.client_id.clone(),
                        session_epoch: session_epoch.or(cur.session_epoch),
                        state: target_state,
                        delay_secs: if delay_secs > 0 {
                            delay_secs
                        } else {
                            cur.delay_secs
                        },
                        created_at_ms: cur.created_at_ms,
                        closed_at_ms: closed_at_ms.or(cur.closed_at_ms),
                        due_at_ms: due_at_ms.or(cur.due_at_ms),
                        next_wake_ms,
                        retry_count: 0,
                        work_version: cur.work_version.saturating_add(1),
                        kv_revision: cur.kv_revision.max(kv_revision),
                        owner_broker_id: cur.owner_broker_id,
                        owner_incarnation_id: cur.owner_incarnation_id,
                    };
                    (Some(cur), next, Condition::Revision(rec.revision))
                }
                None => {
                    let next = WillWork {
                        will_id,
                        client_id: client_id.to_owned(),
                        session_epoch,
                        state: target_state,
                        delay_secs,
                        created_at_ms: now_ms,
                        closed_at_ms,
                        due_at_ms,
                        next_wake_ms,
                        retry_count: 0,
                        work_version: 1,
                        kv_revision,
                        owner_broker_id: None,
                        owner_incarnation_id: None,
                    };
                    (None, next, Condition::Absent)
                }
            };

            match kv
                .write_batch(
                    Uuid::new_v4(),
                    &[Mutation::put(pkey.clone(), encode_will_work(&next)?).when(cond)],
                )
                .await
            {
                Ok(_) => {
                    self.update_will_secondary_indexes(prev.as_ref(), Some(&next))
                        .await?;
                    return Ok(());
                }
                Err(KvError::Conflict { .. }) if attempt + 1 < MAX_CAS_RETRIES => continue,
                Err(e) => return Err(e.into()),
            }
        }
        Ok(())
    }

    async fn update_will_secondary_indexes(
        &self,
        prev: Option<&WillWork>,
        next: Option<&WillWork>,
    ) -> Result<(), BrokerError> {
        let kv = self.client()?;
        if let Some(p) = prev {
            if let Some(old_wake) = p.next_wake_ms
                && next.is_none_or(|n| n.state != p.state || n.next_wake_ms != Some(old_wake))
            {
                self.delete_best_effort(will_wake_key(
                    self.table,
                    &p.client_id,
                    p.state,
                    old_wake,
                    p.will_id,
                ))
                .await;
            }
            if p.state == WorkState::Staging
                && next.is_none_or(|n| n.state != WorkState::Staging)
                && let (Some(b), Some(inc)) = (p.owner_broker_id, p.owner_incarnation_id)
            {
                self.delete_best_effort(owner_staging_will_key(
                    self.table,
                    b,
                    inc,
                    &p.client_id,
                    p.will_id,
                ))
                .await;
            }
        }
        if let Some(n) = next
            && let Some(new_wake) = n.next_wake_ms
            && prev.is_none_or(|p| p.state != n.state || p.next_wake_ms != Some(new_wake))
        {
            kv.put(
                Uuid::new_v4(),
                will_wake_key(self.table, &n.client_id, n.state, new_wake, n.will_id),
                Bytes::new(),
            )
            .await?;
        }
        Ok(())
    }

    /// Scan due Will work items in `state` within a single `NS_INDEX` shard.
    pub async fn list_will_work_in_shard(
        &self,
        shard: u8,
        state: WorkState,
        now_ms: u64,
        after: Option<(u64, Uuid)>,
        limit: u32,
    ) -> Result<WillWorkPage, BrokerError> {
        let kv = self.client()?;
        let prefix = index_shard_prefix(shard);
        let mut start = BytesMut::with_capacity(SHARD_PREFIX_LEN + 27);
        start.put_slice(&prefix);
        start.put_u8(TAG_WILL_WAKE);
        start.put_u8(state as u8);
        if let Some((wake, id)) = after {
            start.put_u64(wake);
            start.put_slice(id.as_bytes());
            start.put_u8(0);
        }
        let end = if now_ms == u64::MAX {
            Bytes::copy_from_slice(&[
                prefix[0],
                prefix[1],
                TAG_WILL_WAKE,
                (state as u8).saturating_add(1),
            ])
        } else {
            let mut b = BytesMut::with_capacity(SHARD_PREFIX_LEN + 10);
            b.put_slice(&prefix);
            b.put_u8(TAG_WILL_WAKE);
            b.put_u8(state as u8);
            b.put_u64(now_ms + 1);
            b.freeze()
        };
        let rows = self
            .scan_range_bounded(kv, start.freeze(), end, limit as usize)
            .await?;
        let mut parsed = Vec::with_capacity(rows.len());
        for (key, _) in rows {
            let Some((k_shard, body)) = parse_index_shard_prefix(&key.partition.key) else {
                continue;
            };
            if k_shard != shard
                || body.len() != 26
                || body[0] != TAG_WILL_WAKE
                || body[1] != state as u8
            {
                continue;
            }
            let wake = u64::from_be_bytes(body[2..10].try_into().unwrap());
            let Ok(id) = Uuid::from_slice(&body[10..26]) else {
                continue;
            };
            parsed.push((key, wake, id));
        }
        let next = if parsed.len() == limit as usize {
            parsed.last().map(|&(_, wake, id)| (wake, id))
        } else {
            None
        };
        if parsed.is_empty() {
            return Ok(WillWorkPage {
                rows: Vec::new(),
                next,
            });
        }
        let pkeys: Vec<Key> = parsed
            .iter()
            .map(|(_, _, id)| will_primary_key_for_shard(self.table, shard, *id))
            .collect();
        let recs = kv.multi_get(&pkeys).await?;
        let mut valid = Vec::with_capacity(parsed.len());
        for ((wkey, wake, id), rec_opt) in parsed.into_iter().zip(recs) {
            match rec_opt {
                Some(rec) => match decode_will_work(rec.value) {
                    Ok(work) if work.state == state && work.next_wake_ms == Some(wake) => {
                        valid.push(work);
                    }
                    Ok(_) => self.delete_best_effort(wkey).await,
                    Err(e) => {
                        log::error!("skipping malformed MQTT Will {id} in {state:?}: {e}");
                    }
                },
                None => self.delete_best_effort(wkey).await,
            }
        }
        Ok(WillWorkPage { rows: valid, next })
    }

    /// Cross-shard convenience scan of due Will work items in `state`, merged by `(next_wake_ms, will_id)`.
    pub async fn list_will_work(
        &self,
        state: WorkState,
        now_ms: u64,
        after: Option<(u64, Uuid)>,
        limit: u32,
    ) -> Result<WillWorkPage, BrokerError> {
        let per_shard = self
            .for_each_shard(|store, shard| async move {
                store
                    .list_will_work_in_shard(shard, state, now_ms, after, limit)
                    .await
            })
            .await?;
        let mut merged: Vec<WillWork> = per_shard
            .into_iter()
            .flat_map(|(_, page)| page.rows)
            .collect();
        merged.sort_by_key(|w| (w.next_wake_ms.unwrap_or(u64::MAX), w.will_id));
        let has_more = merged.len() > limit as usize;
        merged.truncate(limit as usize);
        let next = if has_more || merged.len() == limit as usize {
            merged
                .last()
                .and_then(|w| Some((w.next_wake_ms?, w.will_id)))
        } else {
            None
        };
        Ok(WillWorkPage { rows: merged, next })
    }

    pub async fn queue_will_cleanup(
        &self,
        work: &WillWork,
        now_ms: u64,
    ) -> Result<bool, BrokerError> {
        let kv = self.client()?;
        let pkey = will_primary_key(self.table, &work.client_id, work.will_id);
        let Some(rec) = kv.get(&pkey).await? else {
            return Ok(false);
        };
        let cur = decode_will_work(rec.value)?;
        if cur.state != work.state
            || cur.work_version != work.work_version
            || (cur.state == WorkState::Staging && cur.next_wake_ms.is_none_or(|w| w > now_ms))
        {
            return Ok(false);
        }
        let next = WillWork {
            state: WorkState::Cleanup,
            next_wake_ms: Some(now_ms),
            retry_count: 0,
            work_version: cur.work_version.saturating_add(1),
            ..cur.clone()
        };
        match kv
            .write_batch(
                Uuid::new_v4(),
                &[Mutation::put(pkey, encode_will_work(&next)?)
                    .when(Condition::Revision(rec.revision))],
            )
            .await
        {
            Ok(_) => {
                self.update_will_secondary_indexes(Some(&cur), Some(&next))
                    .await?;
                Ok(true)
            }
            Err(KvError::Conflict { .. }) => Ok(false),
            Err(e) => Err(e.into()),
        }
    }

    pub async fn retry_will(
        &self,
        work: &WillWork,
        next_wake_ms: u64,
    ) -> Result<bool, BrokerError> {
        if !matches!(work.state, WorkState::Ready | WorkState::Cleanup) {
            return Ok(false);
        }
        let kv = self.client()?;
        let pkey = will_primary_key(self.table, &work.client_id, work.will_id);
        let Some(rec) = kv.get(&pkey).await? else {
            return Ok(false);
        };
        let cur = decode_will_work(rec.value)?;
        if cur.state != work.state || cur.work_version != work.work_version {
            return Ok(false);
        }
        let next = WillWork {
            next_wake_ms: Some(next_wake_ms),
            retry_count: cur.retry_count.saturating_add(1),
            work_version: cur.work_version.saturating_add(1),
            ..cur.clone()
        };
        match kv
            .write_batch(
                Uuid::new_v4(),
                &[Mutation::put(pkey, encode_will_work(&next)?)
                    .when(Condition::Revision(rec.revision))],
            )
            .await
        {
            Ok(_) => {
                self.update_will_secondary_indexes(Some(&cur), Some(&next))
                    .await?;
                Ok(true)
            }
            Err(KvError::Conflict { .. }) => Ok(false),
            Err(e) => Err(e.into()),
        }
    }

    pub async fn remove_will_work(&self, work: &WillWork) -> Result<bool, BrokerError> {
        if work.state != WorkState::Cleanup {
            return Ok(false);
        }
        let kv = self.client()?;
        let pkey = will_primary_key(self.table, &work.client_id, work.will_id);
        let Some(rec) = kv.get(&pkey).await? else {
            return Ok(false);
        };
        let cur = decode_will_work(rec.value)?;
        if cur.state != WorkState::Cleanup || cur.work_version != work.work_version {
            return Ok(false);
        }
        match kv
            .write_batch(
                Uuid::new_v4(),
                &[Mutation::delete(pkey).when(Condition::Revision(rec.revision))],
            )
            .await
        {
            Ok(_) => {
                self.update_will_secondary_indexes(Some(&cur), None).await?;
                Ok(true)
            }
            Err(KvError::Conflict { .. }) => Ok(false),
            Err(e) => Err(e.into()),
        }
    }

    /// Bounded sample of Will work counts by state (0..=4) and oldest overdue `due_at_ms`.
    pub async fn sample_will_backlog(&self, now_ms: u64) -> Result<([u64; 5], u64), BrokerError> {
        let per_shard_cap = 4096usize.div_ceil(INDEX_SHARD_COUNT as usize);
        let per_shard = self
            .for_each_shard(|store, shard| async move {
                let kv = store.client()?;
                let rows = store
                    .scan_range_bounded(
                        kv,
                        shard_tag_start(shard, TAG_WILL_PRIMARY),
                        shard_tag_end(shard, TAG_WILL_PRIMARY),
                        per_shard_cap,
                    )
                    .await?;
                let mut counts = [0u64; 5];
                let mut overdue = 0u64;
                for (_, rec) in rows {
                    if let Ok(work) = decode_will_work(rec.value) {
                        counts[work.state as usize] += 1;
                        if matches!(work.state, WorkState::Waiting | WorkState::Ready)
                            && let Some(due) = work.due_at_ms
                        {
                            overdue = overdue.max(now_ms.saturating_sub(due));
                        }
                    }
                }
                Ok((counts, overdue))
            })
            .await?;

        let mut total = [0u64; 5];
        let mut max_overdue = 0u64;
        for (_, (counts, overdue)) in per_shard {
            for (dst, src) in total.iter_mut().zip(counts) {
                *dst += src;
            }
            max_overdue = max_overdue.max(overdue);
        }
        Ok((total, max_overdue))
    }

    /// Exact count of all Will work rows (up to the sample cap; used by tests & metrics).
    pub async fn count_will_work(&self) -> Result<u64, BrokerError> {
        let (counts, _) = self.sample_will_backlog(0).await?;
        Ok(counts.iter().sum())
    }

    /// Force-expire all `Staging` Will wake times for `client_id` (test helper).
    /// Scans only `client_id`'s single `NS_INDEX` shard.
    pub async fn expire_staging_wills_for_client(
        &self,
        client_id: &str,
        new_wake_ms: u64,
    ) -> Result<u64, BrokerError> {
        let kv = self.client()?;
        let shard = index_shard(client_id);
        let rows = self
            .scan_range_bounded(
                kv,
                shard_tag_start(shard, TAG_WILL_PRIMARY),
                shard_tag_end(shard, TAG_WILL_PRIMARY),
                4096,
            )
            .await?;
        let mut updated = 0u64;
        for (pkey, rec) in rows {
            let Ok(cur) = decode_will_work(rec.value) else {
                continue;
            };
            if cur.state != WorkState::Staging || cur.client_id != client_id {
                continue;
            }
            let next = WillWork {
                next_wake_ms: Some(new_wake_ms),
                work_version: cur.work_version.saturating_add(1),
                ..cur.clone()
            };
            match kv
                .write_batch(
                    Uuid::new_v4(),
                    &[Mutation::put(pkey, encode_will_work(&next)?)
                        .when(Condition::Revision(rec.revision))],
                )
                .await
            {
                Ok(_) => {
                    self.update_will_secondary_indexes(Some(&cur), Some(&next))
                        .await?;
                    updated += 1;
                }
                Err(KvError::Conflict { .. }) => {}
                Err(e) => return Err(e.into()),
            }
        }
        Ok(updated)
    }
}
