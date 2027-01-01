//! M6c generation purge queue (`b"G"`, `b"P"`) in `NS_INDEX = 6`.

use broker_core::errors::BrokerError;
use bytes::{BufMut, Bytes, BytesMut};
use partition_client::{Condition, Error as KvError, Key, Mutation};
use uuid::Uuid;

use crate::client_hash::{
    INDEX_SHARD_COUNT, SHARD_PREFIX_LEN, index_shard_prefix, parse_index_shard_prefix,
};
use crate::will::PurgeWork;

use super::codecs::PurgeRecord;
use super::keys::{
    purge_primary_key, purge_primary_key_for_shard, purge_wake_key, shard_tag_end, shard_tag_start,
};
use super::{IndexStore, TAG_PURGE_PRIMARY, TAG_PURGE_WAKE};

impl IndexStore {
    pub async fn enqueue_purge_work(
        &self,
        client_id: &str,
        generation: Uuid,
        created_at_ms: u64,
        next_wake_ms: u64,
    ) -> Result<(), BrokerError> {
        if generation.is_nil() || client_id.is_empty() {
            return Ok(());
        }
        let kv = self.client()?;
        let gkey = purge_primary_key(self.table, client_id, generation);
        let rec = PurgeRecord {
            created_at_ms,
            next_wake_ms,
            retry_count: 0,
        };
        match kv
            .write_batch(
                Uuid::new_v4(),
                &[Mutation::put(gkey, rec.encode()).when(Condition::Absent)],
            )
            .await
        {
            Ok(_) => {
                kv.put(
                    Uuid::new_v4(),
                    purge_wake_key(self.table, next_wake_ms, client_id, generation),
                    Bytes::new(),
                )
                .await?;
                Ok(())
            }
            Err(KvError::Conflict { .. }) => Ok(()),
            Err(e) => Err(e.into()),
        }
    }

    /// Scan due dead-generation purge items inside a single `NS_INDEX` shard.
    pub async fn list_due_purge_work_in_shard(
        &self,
        shard: u8,
        cutoff_ms: u64,
        after: Option<(u64, &str, Uuid)>,
        limit: u32,
    ) -> Result<Vec<PurgeWork>, BrokerError> {
        let kv = self.client()?;
        let prefix = index_shard_prefix(shard);
        let mut start = BytesMut::with_capacity(SHARD_PREFIX_LEN + 48);
        start.put_slice(&prefix);
        start.put_u8(TAG_PURGE_WAKE);
        if let Some((wake, cid, gen_id)) = after {
            start.put_u64(wake);
            start.put_u16(cid.len() as u16);
            start.put_slice(cid.as_bytes());
            start.put_slice(gen_id.as_bytes());
            start.put_u8(0);
        }
        let end = if cutoff_ms == u64::MAX {
            shard_tag_end(shard, TAG_PURGE_WAKE)
        } else {
            let mut b = BytesMut::with_capacity(SHARD_PREFIX_LEN + 9);
            b.put_slice(&prefix);
            b.put_u8(TAG_PURGE_WAKE);
            b.put_u64(cutoff_ms + 1);
            b.freeze()
        };
        let rows = self
            .scan_range_bounded(kv, start.freeze(), end, limit as usize)
            .await?;
        let mut items = Vec::with_capacity(rows.len());
        for (key, _) in rows {
            let Some((k_shard, body)) = parse_index_shard_prefix(&key.partition.key) else {
                continue;
            };
            if k_shard != shard || body.len() < 27 || body[0] != TAG_PURGE_WAKE {
                continue;
            }
            let wake = u64::from_be_bytes(body[1..9].try_into().unwrap());
            let cid_len = u16::from_be_bytes(body[9..11].try_into().unwrap()) as usize;
            if body.len() != 11 + cid_len + 16 {
                continue;
            }
            let Ok(cid) = std::str::from_utf8(&body[11..11 + cid_len]).map(str::to_owned) else {
                continue;
            };
            let Ok(gen_id) = Uuid::from_slice(&body[11 + cid_len..]) else {
                continue;
            };
            items.push((key, wake, cid, gen_id));
        }
        if items.is_empty() {
            return Ok(Vec::new());
        }
        let gkeys: Vec<Key> = items
            .iter()
            .map(|(_, _, cid, g)| purge_primary_key_for_shard(self.table, shard, cid, *g))
            .collect();
        let recs = kv.multi_get(&gkeys).await?;
        let mut out = Vec::with_capacity(items.len());
        for ((wkey, wake, cid, gen_id), rec_opt) in items.into_iter().zip(recs) {
            match rec_opt {
                Some(rec) => match PurgeRecord::decode(rec.value) {
                    Ok(pr) if pr.next_wake_ms == wake => out.push(PurgeWork {
                        client_id: cid,
                        generation: gen_id,
                        created_at_ms: pr.created_at_ms,
                        next_wake_ms: pr.next_wake_ms,
                        retry_count: pr.retry_count,
                    }),
                    _ => self.delete_best_effort(wkey).await,
                },
                None => self.delete_best_effort(wkey).await,
            }
        }
        Ok(out)
    }

    pub async fn list_due_purge_work(
        &self,
        cutoff_ms: u64,
        after: Option<(u64, &str, Uuid)>,
        limit: u32,
    ) -> Result<Vec<PurgeWork>, BrokerError> {
        let after_owned = after.map(|(wake, cid, g)| (wake, cid.to_owned(), g));
        let per_shard = self
            .for_each_shard(|store, shard| {
                let after_c = after_owned.clone();
                async move {
                    store
                        .list_due_purge_work_in_shard(
                            shard,
                            cutoff_ms,
                            after_c.as_ref().map(|(w, c, g)| (*w, c.as_str(), *g)),
                            limit,
                        )
                        .await
                }
            })
            .await?;
        let mut merged: Vec<PurgeWork> = per_shard.into_iter().flat_map(|(_, rows)| rows).collect();
        // Match `purge_wake_key` ordering (`next_wake_ms || cid_len:u16 || client_id || gen`)
        // so cross-shard `after` pagination never skips entries with shorter ClientIDs.
        merged.sort_by(|a, b| {
            a.next_wake_ms
                .cmp(&b.next_wake_ms)
                .then_with(|| a.client_id.len().cmp(&b.client_id.len()))
                .then_with(|| a.client_id.cmp(&b.client_id))
                .then_with(|| a.generation.cmp(&b.generation))
        });
        merged.truncate(limit as usize);
        Ok(merged)
    }

    pub async fn retry_purge_work(
        &self,
        client_id: &str,
        generation: Uuid,
        next_wake_ms: u64,
    ) -> Result<(), BrokerError> {
        let kv = self.client()?;
        let gkey = purge_primary_key(self.table, client_id, generation);
        let Some(rec) = kv.get(&gkey).await? else {
            return Ok(());
        };
        let cur = PurgeRecord::decode(rec.value)?;
        let next = PurgeRecord {
            created_at_ms: cur.created_at_ms,
            next_wake_ms,
            retry_count: cur.retry_count.saturating_add(1),
        };
        if kv
            .write_batch(
                Uuid::new_v4(),
                &[Mutation::put(gkey, next.encode()).when(Condition::Revision(rec.revision))],
            )
            .await
            .is_ok()
            && cur.next_wake_ms != next_wake_ms
        {
            self.delete_best_effort(purge_wake_key(
                self.table,
                cur.next_wake_ms,
                client_id,
                generation,
            ))
            .await;
            self.put_best_effort(
                purge_wake_key(self.table, next_wake_ms, client_id, generation),
                Bytes::new(),
            )
            .await;
        }
        Ok(())
    }

    pub async fn remove_purge_work(
        &self,
        client_id: &str,
        generation: Uuid,
    ) -> Result<(), BrokerError> {
        let kv = self.client()?;
        let gkey = purge_primary_key(self.table, client_id, generation);
        let Some(rec) = kv.get(&gkey).await? else {
            return Ok(());
        };
        let cur = PurgeRecord::decode(rec.value)?;
        let _ = kv
            .write_batch(
                Uuid::new_v4(),
                &[Mutation::delete(gkey).when(Condition::Revision(rec.revision))],
            )
            .await;
        self.delete_best_effort(purge_wake_key(
            self.table,
            cur.next_wake_ms,
            client_id,
            generation,
        ))
        .await;
        Ok(())
    }

    pub async fn count_purge_work(&self) -> Result<u64, BrokerError> {
        let per_shard_cap = 4096usize.div_ceil(INDEX_SHARD_COUNT as usize);
        let per_shard = self
            .for_each_shard(|store, shard| async move {
                let kv = store.client()?;
                let rows = store
                    .scan_range_bounded(
                        kv,
                        shard_tag_start(shard, TAG_PURGE_PRIMARY),
                        shard_tag_end(shard, TAG_PURGE_PRIMARY),
                        per_shard_cap,
                    )
                    .await?;
                Ok(rows.len() as u64)
            })
            .await?;
        Ok(per_shard.into_iter().map(|(_, n)| n).sum())
    }
}
