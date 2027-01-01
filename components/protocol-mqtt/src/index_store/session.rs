//! M6c session owner and expiry indexes (`b"C"`, `b"O"`, `b"E"`) in `NS_INDEX = 6`.

use std::collections::BTreeSet;

use broker_core::errors::BrokerError;
use bytes::{BufMut, BytesMut};
use partition_client::{Condition, Error as KvError, Key, Mutation};
use uuid::Uuid;

use crate::client_hash::{SHARD_PREFIX_LEN, index_shard_prefix, parse_index_shard_prefix};
use crate::session_store::SessionRoot;
use crate::store::SessionLease;
use crate::will::{WillWork, WorkState};

use super::codecs::{
    ClientIndexPointer, SessionIndexValue, decode_i32_ordered, decode_will_work, encode_i32_ordered,
};
use super::keys::{
    OWNER_KIND_SESSION, OWNER_KIND_STAGING_WILL, client_ptr_key, expiry_key, next_owner_prefix,
    owner_kind_end, owner_session_key, shard_tag_end, shard_tag_start, will_primary_key_for_shard,
};
use super::{IndexStore, MAX_CAS_RETRIES, TAG_EXPIRY, TAG_OWNER};

impl IndexStore {
    /// Monotonically project `SessionRoot` at `kv_revision` into `NS_INDEX` (`b"C"` + `b"O"`/`b"E"`).
    /// Returns `Ok(true)` if `kv_revision` is current (advanced or already at this exact revision),
    /// and `Ok(false)` only if a strictly newer `kv_revision` already superseded it.
    pub async fn sync_session_index(
        &self,
        client_id: &str,
        root: &SessionRoot,
        kv_revision: u64,
    ) -> Result<bool, BrokerError> {
        self.sync_session_index_inner(client_id, root, kv_revision, false, true)
            .await
    }

    /// Like [`Self::sync_session_index`], skipping the initial `get(b"C")` round-trip when
    /// `expect_absent` is `true` (e.g. first `CONNECT` for a brand-new `ClientID`, falling back
    /// to read-modify-CAS on `Conflict`).
    pub async fn sync_session_index_with_hint(
        &self,
        client_id: &str,
        root: &SessionRoot,
        kv_revision: u64,
        expect_absent: bool,
    ) -> Result<bool, BrokerError> {
        self.sync_session_index_inner(client_id, root, kv_revision, expect_absent, true)
            .await
    }

    /// Best-effort reconciliation used on superseded closes: if `b"C"` is already at
    /// `>= kv_revision`, returns `Ok(true)` without issuing a redundant `put(O)` / `put(E)`.
    pub async fn sync_session_index_if_stale(
        &self,
        client_id: &str,
        root: &SessionRoot,
        kv_revision: u64,
    ) -> Result<bool, BrokerError> {
        self.sync_session_index_inner(client_id, root, kv_revision, false, false)
            .await
    }

    async fn sync_session_index_inner(
        &self,
        client_id: &str,
        root: &SessionRoot,
        kv_revision: u64,
        expect_absent: bool,
        ensure_secondary_on_exact_rev: bool,
    ) -> Result<bool, BrokerError> {
        let kv = self.client()?;
        let ckey = client_ptr_key(self.table, client_id);
        let new_ptr = ClientIndexPointer {
            kv_revision,
            connected: root.connected,
            broker_id: root.broker_id,
            incarnation_id: root.incarnation_id,
            expires_at_ms: root.expires_at_ms,
        };
        let mut old_ptr: Option<ClientIndexPointer> = None;
        for attempt in 0..MAX_CAS_RETRIES {
            let cond = if attempt == 0 && expect_absent {
                old_ptr = None;
                Condition::Absent
            } else {
                match kv.get(&ckey).await? {
                    Some(rec) => {
                        let existing = ClientIndexPointer::decode(rec.value)?;
                        if existing.kv_revision > kv_revision {
                            return Ok(false);
                        }
                        if existing.kv_revision == kv_revision {
                            if !ensure_secondary_on_exact_rev {
                                return Ok(true);
                            }
                            // Exact same revision was already projected (e.g. by a concurrent
                            // evicted broker's `reconcile_session_index_from_kv`); keep `old_ptr`
                            // as `None` and still idempotently ensure the active secondary pointer
                            // exists before returning `Ok(true)`.
                            old_ptr = None;
                            break;
                        }
                        old_ptr = Some(existing);
                        Condition::Revision(rec.revision)
                    }
                    None => {
                        old_ptr = None;
                        Condition::Absent
                    }
                }
            };
            match kv
                .write_batch(
                    Uuid::new_v4(),
                    &[Mutation::put(ckey.clone(), new_ptr.encode()).when(cond)],
                )
                .await
            {
                Ok(_) => break,
                Err(KvError::Conflict { .. }) if attempt + 1 < MAX_CAS_RETRIES => continue,
                Err(e) => return Err(e.into()),
            }
        }

        // Remove superseded owner/expiry pointer if it moved.
        if let Some(old) = old_ptr {
            if old.connected
                && (!root.connected
                    || old.broker_id != root.broker_id
                    || old.incarnation_id != root.incarnation_id)
            {
                self.delete_best_effort(owner_session_key(
                    self.table,
                    old.broker_id,
                    old.incarnation_id,
                    client_id,
                ))
                .await;
            }
            if !old.connected
                && let Some(old_exp) = old.expires_at_ms
                && (root.connected || root.expires_at_ms != Some(old_exp))
            {
                self.delete_best_effort(expiry_key(self.table, old_exp, client_id))
                    .await;
            }
        }

        // Install the active secondary pointer.
        let val = SessionIndexValue::from_root(root, kv_revision).encode();
        if root.connected {
            kv.put(
                Uuid::new_v4(),
                owner_session_key(self.table, root.broker_id, root.incarnation_id, client_id),
                val,
            )
            .await?;
        } else if let Some(exp) = root.expires_at_ms {
            kv.put(Uuid::new_v4(), expiry_key(self.table, exp, client_id), val)
                .await?;
        }
        Ok(true)
    }

    pub async fn delete_session_index_up_to(
        &self,
        client_id: &str,
        kv_revision: u64,
    ) -> Result<(), BrokerError> {
        let kv = self.client()?;
        let ckey = client_ptr_key(self.table, client_id);
        for attempt in 0..MAX_CAS_RETRIES {
            let Some(rec) = kv.get(&ckey).await? else {
                return Ok(());
            };
            let existing = ClientIndexPointer::decode(rec.value)?;
            if existing.kv_revision > kv_revision {
                return Ok(());
            }
            match kv
                .write_batch(
                    Uuid::new_v4(),
                    &[Mutation::delete(ckey.clone()).when(Condition::Revision(rec.revision))],
                )
                .await
            {
                Ok(_) => {
                    if existing.connected {
                        self.delete_best_effort(owner_session_key(
                            self.table,
                            existing.broker_id,
                            existing.incarnation_id,
                            client_id,
                        ))
                        .await;
                    } else if let Some(exp) = existing.expires_at_ms {
                        self.delete_best_effort(expiry_key(self.table, exp, client_id))
                            .await;
                    }
                    return Ok(());
                }
                Err(KvError::Conflict { .. }) if attempt + 1 < MAX_CAS_RETRIES => continue,
                Err(e) => return Err(e.into()),
            }
        }
        Ok(())
    }

    pub async fn delete_owner_session_pointer(
        &self,
        broker_id: i32,
        incarnation_id: u64,
        client_id: &str,
    ) {
        self.delete_best_effort(owner_session_key(
            self.table,
            broker_id,
            incarnation_id,
            client_id,
        ))
        .await;
    }

    pub async fn delete_expiry_pointer(&self, expires_at_ms: u64, client_id: &str) {
        self.delete_best_effort(expiry_key(self.table, expires_at_ms, client_id))
            .await;
    }

    /// O(due) sorted scan over `shard || b"E" || expires_at_ms || client_id` within one shard.
    pub async fn list_expired_sessions_in_shard(
        &self,
        shard: u8,
        now_ms: u64,
        after: Option<(u64, &str)>,
        limit: u32,
    ) -> Result<Vec<(String, SessionLease)>, BrokerError> {
        let kv = self.client()?;
        let prefix = index_shard_prefix(shard);
        let mut start = BytesMut::with_capacity(SHARD_PREFIX_LEN + 32);
        start.put_slice(&prefix);
        start.put_u8(TAG_EXPIRY);
        if let Some((exp, cid)) = after {
            start.put_u64(exp);
            start.put_slice(cid.as_bytes());
            start.put_u8(0);
        }
        let end = if now_ms == u64::MAX {
            shard_tag_end(shard, TAG_EXPIRY)
        } else {
            let mut b = BytesMut::with_capacity(SHARD_PREFIX_LEN + 9);
            b.put_slice(&prefix);
            b.put_u8(TAG_EXPIRY);
            b.put_u64(now_ms + 1);
            b.freeze()
        };
        let rows = self
            .scan_range_bounded(kv, start.freeze(), end, limit as usize)
            .await?;
        let mut out = Vec::with_capacity(rows.len());
        for (key, rec) in rows {
            let Some((k_shard, body)) = parse_index_shard_prefix(&key.partition.key) else {
                continue;
            };
            if k_shard != shard || body.len() <= 9 || body[0] != TAG_EXPIRY {
                continue;
            }
            let Ok(client_id) = std::str::from_utf8(&body[9..]) else {
                continue;
            };
            if let Ok(val) = SessionIndexValue::decode(rec.value) {
                out.push((client_id.to_owned(), val.into_lease()));
            }
        }
        Ok(out)
    }

    /// Cross-shard convenience scan of due expired sessions, merged by `(expires_at_ms, client_id)`.
    pub async fn list_expired_sessions(
        &self,
        now_ms: u64,
        after: Option<(u64, &str)>,
        limit: u32,
    ) -> Result<Vec<(String, SessionLease)>, BrokerError> {
        let after_owned = after.map(|(exp, cid)| (exp, cid.to_owned()));
        let per_shard = self
            .for_each_shard(|store, shard| {
                let after_c = after_owned.clone();
                async move {
                    store
                        .list_expired_sessions_in_shard(
                            shard,
                            now_ms,
                            after_c.as_ref().map(|(e, c)| (*e, c.as_str())),
                            limit,
                        )
                        .await
                }
            })
            .await?;
        let mut merged: Vec<(String, SessionLease)> =
            per_shard.into_iter().flat_map(|(_, rows)| rows).collect();
        merged.sort_by(|(cid_a, la), (cid_b, lb)| {
            la.expires_at_ms
                .cmp(&lb.expires_at_ms)
                .then_with(|| cid_a.cmp(cid_b))
        });
        merged.truncate(limit as usize);
        Ok(merged)
    }

    async fn list_connected_owners_in_shard(
        &self,
        shard: u8,
        after: Option<(i32, u64)>,
        limit: u32,
    ) -> Result<Vec<(i32, u64)>, BrokerError> {
        let kv = self.client()?;
        let end = shard_tag_end(shard, TAG_OWNER);
        let mut cur_start = match after {
            Some((b, inc)) => next_owner_prefix(shard, b, inc),
            None => shard_tag_start(shard, TAG_OWNER),
        };
        let mut owners = Vec::new();
        while owners.len() < limit as usize && cur_start < end {
            let page = self
                .scan_range_bounded(kv, cur_start.clone(), end.clone(), 1)
                .await?;
            let Some((key, _)) = page.into_iter().next() else {
                break;
            };
            let Some((k_shard, body)) = parse_index_shard_prefix(&key.partition.key) else {
                break;
            };
            if k_shard != shard || body.len() < 13 || body[0] != TAG_OWNER {
                break;
            }
            let b_ord = u32::from_be_bytes(body[1..5].try_into().unwrap());
            let inc = u64::from_be_bytes(body[5..13].try_into().unwrap());
            let broker_id = decode_i32_ordered(b_ord);
            owners.push((broker_id, inc));
            cur_start = next_owner_prefix(shard, broker_id, inc);
        }
        Ok(owners)
    }

    /// O(distinct owners) discovery of connected `(broker_id, incarnation_id)` pairs across all
    /// `NS_INDEX` shards. **Fail-closed:** returns `Err` if any shard fails so callers like
    /// `gc_incarnation_deaths_except` never act on an incomplete owner set.
    pub async fn list_connected_owners(
        &self,
        after: Option<(i32, u64)>,
        limit: u32,
    ) -> Result<Vec<(i32, u64)>, BrokerError> {
        let per_shard = self
            .for_each_shard(|store, shard| async move {
                store
                    .list_connected_owners_in_shard(shard, after, limit)
                    .await
            })
            .await?;
        let mut unique = BTreeSet::new();
        for (_, rows) in per_shard {
            for owner in rows {
                unique.insert(owner);
            }
        }
        Ok(unique.into_iter().take(limit as usize).collect())
    }

    /// Scan connected sessions owned by `(broker_id, incarnation_id)` inside one `NS_INDEX` shard.
    pub async fn list_connected_sessions_by_broker_in_shard(
        &self,
        shard: u8,
        broker_id: i32,
        incarnation_id: u64,
        after: Option<&str>,
        limit: u32,
    ) -> Result<Vec<(String, SessionLease)>, BrokerError> {
        let kv = self.client()?;
        let prefix = index_shard_prefix(shard);
        let mut start = BytesMut::with_capacity(SHARD_PREFIX_LEN + 15 + after.map_or(0, str::len));
        start.put_slice(&prefix);
        start.put_u8(TAG_OWNER);
        start.put_u32(encode_i32_ordered(broker_id));
        start.put_u64(incarnation_id);
        start.put_u8(OWNER_KIND_SESSION);
        if let Some(cid) = after {
            start.put_slice(cid.as_bytes());
            start.put_u8(0);
        }
        let end = owner_kind_end(shard, broker_id, incarnation_id, OWNER_KIND_SESSION);
        let rows = self
            .scan_range_bounded(kv, start.freeze(), end, limit as usize)
            .await?;
        let mut out = Vec::with_capacity(rows.len());
        for (key, rec) in rows {
            let Some((k_shard, body)) = parse_index_shard_prefix(&key.partition.key) else {
                continue;
            };
            if k_shard != shard
                || key.row.as_ref() != b"s"
                || body.len() <= 14
                || body[0] != TAG_OWNER
                || body[13] != OWNER_KIND_SESSION
            {
                continue;
            }
            let Ok(client_id) = std::str::from_utf8(&body[14..]) else {
                continue;
            };
            if let Ok(val) = SessionIndexValue::decode(rec.value) {
                out.push((client_id.to_owned(), val.into_lease()));
            }
        }
        Ok(out)
    }

    pub async fn list_connected_sessions_by_broker(
        &self,
        broker_id: i32,
        incarnation_id: u64,
        after: Option<&str>,
        limit: u32,
    ) -> Result<Vec<(String, SessionLease)>, BrokerError> {
        let after_owned = after.map(str::to_owned);
        let per_shard = self
            .for_each_shard(|store, shard| {
                let after_c = after_owned.clone();
                async move {
                    store
                        .list_connected_sessions_by_broker_in_shard(
                            shard,
                            broker_id,
                            incarnation_id,
                            after_c.as_deref(),
                            limit,
                        )
                        .await
                }
            })
            .await?;
        let mut merged: Vec<(String, SessionLease)> =
            per_shard.into_iter().flat_map(|(_, rows)| rows).collect();
        merged.sort_by(|(a, _), (b, _)| a.cmp(b));
        merged.truncate(limit as usize);
        Ok(merged)
    }

    /// Scan `Staging` Wills owned by `(broker_id, incarnation_id)` inside one `NS_INDEX` shard.
    ///
    /// Isolated under `OWNER_KIND_STAGING_WILL` (`b'w'`) so ordinary connected session rows
    /// (`b's'`) can never exhaust the scan budget.
    pub async fn list_staging_wills_by_owner_in_shard(
        &self,
        shard: u8,
        broker_id: i32,
        incarnation_id: u64,
        limit: u32,
    ) -> Result<Vec<WillWork>, BrokerError> {
        let kv = self.client()?;
        let prefix = index_shard_prefix(shard);
        let mut start = BytesMut::with_capacity(SHARD_PREFIX_LEN + 14);
        start.put_slice(&prefix);
        start.put_u8(TAG_OWNER);
        start.put_u32(encode_i32_ordered(broker_id));
        start.put_u64(incarnation_id);
        start.put_u8(OWNER_KIND_STAGING_WILL);
        let end = owner_kind_end(shard, broker_id, incarnation_id, OWNER_KIND_STAGING_WILL);
        let rows = self
            .scan_range_bounded(kv, start.freeze(), end, limit as usize)
            .await?;
        let mut ids = Vec::with_capacity(rows.len());
        let mut stale_keys = Vec::new();
        for (key, _) in rows {
            if key.row.len() == 17
                && key.row[0] == b'w'
                && let Ok(will_id) = Uuid::from_slice(&key.row[1..17])
            {
                ids.push((key, will_id));
            }
        }
        if ids.is_empty() {
            return Ok(Vec::new());
        }
        let pkeys: Vec<Key> = ids
            .iter()
            .map(|(_, id)| will_primary_key_for_shard(self.table, shard, *id))
            .collect();
        let loaded = kv.multi_get(&pkeys).await?;
        let mut out = Vec::with_capacity(ids.len());
        for ((okey, _), rec_opt) in ids.into_iter().zip(loaded) {
            match rec_opt {
                Some(rec) => match decode_will_work(rec.value) {
                    Ok(w) if w.state == WorkState::Staging => out.push(w),
                    _ => stale_keys.push(okey),
                },
                None => stale_keys.push(okey),
            }
        }
        for sk in stale_keys {
            self.delete_best_effort(sk).await;
        }
        Ok(out)
    }

    pub async fn list_staging_wills_by_owner(
        &self,
        broker_id: i32,
        incarnation_id: u64,
        limit: u32,
    ) -> Result<Vec<WillWork>, BrokerError> {
        let per_shard = self
            .for_each_shard(|store, shard| async move {
                store
                    .list_staging_wills_by_owner_in_shard(shard, broker_id, incarnation_id, limit)
                    .await
            })
            .await?;
        let mut out: Vec<WillWork> = per_shard.into_iter().flat_map(|(_, rows)| rows).collect();
        // Order oldest-first globally so early shards never starve staging Wills on later shards.
        out.sort_by_key(|w| (w.created_at_ms, w.will_id));
        out.truncate(limit as usize);
        Ok(out)
    }
}
