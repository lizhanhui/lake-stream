mod batch;
mod claim;
mod fifo;
mod replay;
mod timers;
mod transfer;

use std::collections::BTreeMap;
use std::sync::{Mutex as StdMutex, atomic::Ordering};
use std::time::{Duration, Instant};

use futures_util::future::try_join_all;
use partition_client::{Key, Mutation};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use uuid::Uuid;

pub(super) use self::batch::QueueCoordinator;
use self::batch::{PrefetchedSend, SendItem};
use self::replay::Replay;
use super::{
    Guard, Header, Prefetched, Queue, Store,
    keys::row,
    payload::Pointer,
    store::{Version, check, delete, put, retry},
};
use crate::{Error, Result, attributes};

#[derive(Serialize, Deserialize, Clone, Copy, PartialEq)]
enum State {
    Ready(u64),
    Delayed(u64),
    Leased(u64),
    Moving(Uuid),
}

#[derive(Serialize, Deserialize)]
struct Message {
    id: Uuid,
    fifo: Option<Fifo>,
    pointer: Pointer,
    sender: String,
    tenant: String,
    sent: u64,
    size: u64,
    state: State,
    count: u64,
    local_count: u64,
    source_arn: Option<String>,
    first: u64,
    start: u64,
    nonce: Uuid,
}

#[derive(Serialize, Deserialize)]
struct Fifo {
    sequence: u128,
    dedup: String,
    lease_version: u64,
}

#[derive(Serialize, Deserialize)]
struct Receipt {
    generation: u64,
    id: Uuid,
    count: u64,
    nonce: Uuid,
}

#[derive(Default, Serialize, Deserialize)]
pub(in crate::queue) struct Tenant {
    ready: u64,
    leased: u64,
    turn: u64,
}

fn index(g: u64, tag: u8, time: u64, id: Uuid) -> Vec<u8> {
    [row(g, tag).as_slice(), &time.to_be_bytes(), id.as_bytes()].concat()
}
pub(in crate::queue) fn by_tenant(g: u64, tag: u8, tenant: &str) -> Vec<u8> {
    [
        row(g, tag).as_slice(),
        &[tenant.len() as u8],
        tenant.as_bytes(),
    ]
    .concat()
}
fn message(q: &Queue, g: u64, id: Uuid) -> Key {
    q.group
        .key([row(g, b'M').as_slice(), id.as_bytes()].concat())
}
fn position(g: u64, m: &Message) -> Vec<u8> {
    match m.state {
        State::Ready(_) if m.fifo.is_some() && m.local_count == 0 => index(g, b'U', m.sent, m.id),
        State::Ready(order) => [
            by_tenant(g, b'R', &m.tenant).as_slice(),
            &order.to_be_bytes(),
            m.id.as_bytes(),
        ]
        .concat(),
        State::Delayed(t) => index(g, b'D', t, m.id),
        State::Leased(t) => index(g, b'V', t, m.id),
        State::Moving(id) => index(g, b'X', 0, id),
    }
}
fn turn(g: u64, tenant: &str, order: u64) -> Vec<u8> {
    [
        row(g, b'P').as_slice(),
        &order.to_be_bytes(),
        tenant.as_bytes(),
    ]
    .concat()
}
fn item_id(row: &[u8]) -> Result<Uuid> {
    Uuid::from_slice(&row[row.len().saturating_sub(16)..]).map_err(|_| Error::ServiceUnavailable)
}
impl Header {
    fn next(&mut self) -> u64 {
        self.order += 1;
        self.order
    }
}

// All edits to a message and its schedule are serialized by the generation's H.
// Accumulate shared tenant counters once even for multi-message claims.
struct Decision<'a> {
    q: &'a Queue,
    g: u64,
    h: Version<Header>,
    ops: Vec<Mutation>,
    deltas: BTreeMap<String, (i64, i64, bool)>,
    members: fifo::Changes,
    turn_revs: BTreeMap<Vec<u8>, u64>,
    prefetched_tenants: BTreeMap<String, Option<Version<Tenant>>>,
}
impl<'a> Decision<'a> {
    pub(super) fn from_header(q: &'a Queue, guard: &Version<Guard>, h: Version<Header>) -> Self {
        Self {
            q,
            g: guard.value.generation,
            h,
            ops: vec![check(q.group.key(b"Q"), guard.rev)],
            deltas: BTreeMap::new(),
            members: BTreeMap::new(),
            turn_revs: BTreeMap::new(),
            prefetched_tenants: BTreeMap::new(),
        }
    }

    pub(super) fn record_tenant(&mut self, tenant: String, value: Option<Version<Tenant>>) {
        self.prefetched_tenants.insert(tenant, value);
    }

    pub(super) fn record_turn_revs(&mut self, rows: &[(Key, partition_client::Record)]) {
        for (k, r) in rows {
            self.turn_revs.insert(k.row.to_vec(), r.revision);
        }
    }

    async fn allocate_sequence(&mut self, s: &Store) -> Result<u128> {
        let key = self.q.group.key(b"S");
        let last = s.required::<u128>(key.clone()).await?;
        let sequence = last.value.checked_add(1).ok_or(Error::OverLimit)?;
        self.ops.push(put(key, &sequence, Some(last.rev))?);
        Ok(sequence)
    }
    fn count(&mut self, m: &Message, d: i64) -> Result<()> {
        if matches!(m.state, State::Moving(_)) {
            return Ok(());
        }
        let delta = m
            .fifo
            .is_none()
            .then(|| self.deltas.entry(m.tenant.clone()).or_default());
        let count = match m.state {
            State::Ready(_) => {
                if let Some(delta) = delta {
                    delta.0 += d;
                    delta.2 |= d < 0;
                }
                &mut self.h.value.ready
            }
            State::Moving(_) => unreachable!(),
            State::Delayed(_) => &mut self.h.value.delayed,
            State::Leased(_) => {
                if let Some(delta) = delta {
                    delta.1 += d;
                }
                &mut self.h.value.leased
            }
        };
        *count = count.checked_add_signed(d).ok_or(Error::Conflict)?;
        Ok(())
    }
    fn remove(&mut self, m: &Message, rev: u64) -> Result<()> {
        self.count(m, -1)?;
        // M and the scheduling row are always rewritten in the same batch.
        self.ops
            .push(delete(self.q.group.key(position(self.g, m)), rev));
        Ok(())
    }
    fn insert(&mut self, m: &Message, rev: Option<u64>) -> Result<()> {
        self.count(m, 1)?;
        if let Some(fifo) = &m.fifo {
            self.member(m, fifo.sequence, rev)?;
        }
        self.ops.push(put(message(self.q, self.g, m.id), m, rev)?);
        self.ops
            .push(put(self.q.group.key(position(self.g, m)), &m.count, None)?);
        Ok(())
    }
    async fn finish(mut self, s: &Store) -> Result<()> {
        self.schedule_heads(s).await?;
        let group = &self.q.group;
        let active_deltas: Vec<(String, (i64, i64, bool))> = self
            .deltas
            .into_iter()
            .filter(|(_, (ready, leased, served))| (*ready, *leased) != (0, 0) || *served)
            .collect();
        let missing_keys: Vec<Key> = active_deltas
            .iter()
            .filter(|(tenant, _)| !self.prefetched_tenants.contains_key(tenant))
            .map(|(tenant, _)| group.key(by_tenant(self.g, b'F', tenant)))
            .collect();
        let mut fetched_missing = if missing_keys.is_empty() {
            Vec::new().into_iter()
        } else {
            s.get_many::<Tenant>(missing_keys).await?.into_iter()
        };
        for (tenant, (ready, leased, served)) in active_deltas {
            let old = match self.prefetched_tenants.remove(&tenant) {
                Some(cached) => cached,
                None => fetched_missing.next().unwrap_or(None),
            };
            let key = group.key(by_tenant(self.g, b'F', &tenant));
            let rev = old.as_ref().map(|t| t.rev);
            let mut t = old.map(|t| t.value).unwrap_or_default();
            let before = t.ready;
            t.ready = t.ready.checked_add_signed(ready).ok_or(Error::Conflict)?;
            t.leased = t.leased.checked_add_signed(leased).ok_or(Error::Conflict)?;
            // A pressure decrease can cancel an order increment. Never put
            // and delete the same turn key within a single PS transaction.
            let old_turn = t.turn;
            if t.ready > 0 && (before == 0 || served) {
                t.turn = self.h.value.next() + t.leased.min(64);
            }
            if before > 0 && (t.ready == 0 || old_turn != t.turn) {
                let row_bytes = turn(self.g, &tenant, old_turn);
                let k = group.key(&row_bytes);
                let old_rev = match self.turn_revs.get(&row_bytes) {
                    Some(&rev) => rev,
                    None => s.required::<String>(k.clone()).await?.rev,
                };
                self.ops.push(delete(k, old_rev));
            }
            if t.ready > 0 && (before == 0 || old_turn != t.turn) {
                self.ops.push(put(
                    group.key(turn(self.g, &tenant, t.turn)),
                    &tenant,
                    None,
                )?);
            }
            if t.ready + t.leased == 0 {
                self.ops.push(delete(key, rev.ok_or(Error::Conflict)?))
            } else {
                self.ops.push(put(key, &t, rev)?)
            }
        }
        self.ops.push(put(
            group.key(row(self.g, b'H')),
            &self.h.value,
            Some(self.h.rev),
        )?);
        s.commit(&self.ops).await?;
        s.notify(self.q.id);
        Ok(())
    }
}

impl Store {
    async fn decision<'a>(&self, q: &'a Queue, guard: &Version<Guard>) -> Result<Decision<'a>> {
        let g = guard.value.generation;
        let h = self.required(q.group.key(row(g, b'H'))).await?;
        Ok(Decision::from_header(q, guard, h))
    }
    #[cfg(test)]
    pub(crate) async fn send(&self, q: &Queue, input: &Value, sender: &str) -> Result<Value> {
        self.send_with_prefetch(q, None, input, sender).await
    }

    pub(crate) async fn send_with_prefetch(
        &self,
        q: &Queue,
        prefetched: Option<Prefetched>,
        input: &Value,
        sender: &str,
    ) -> Result<Value> {
        let size = attributes::validate(input, q.fifo())?;
        let delay = input
            .get("DelaySeconds")
            .map(|n| {
                n.as_u64()
                    .filter(|d| *d <= 900)
                    .ok_or(Error::InvalidParameterValue)
            })
            .transpose()?;
        let (initial, prefetched_header, prefetched_tenant, prefetched_epoch) = match prefetched {
            Some(p) => (p.guard, p.header, p.default_tenant, Some(p.epoch)),
            None => (self.guard(q).await?, None, None, None),
        };
        if size > initial.value.spec.maximum {
            return Err(Error::InvalidParameterValue);
        }
        let g = initial.value.generation;
        if g != q.generation {
            return Err(Error::ServiceUnavailable);
        }
        let dedup = if q.fifo() {
            let key = replay::dedup_id(input, initial.value.spec.content_dedup)?;
            if let Some(hit) = self
                .get::<Replay<Value>>(replay::key(q, b'd', &key))
                .await?
                && hit.value.expires > self.now()?
            {
                return Ok(hit.value.result);
            }
            Some(key)
        } else {
            None
        };
        let size = size as u64;
        // Decline a full queue before appending, then enforce again in the
        // publication CAS. Storage shares follow the directory quota slots.
        let coord = self.coordinator(q.id);
        let (epoch_before, header, default_tenant) = match (prefetched_epoch, prefetched_header) {
            (Some(ep), Some(h)) => (ep, h, prefetched_tenant),
            _ => {
                let ep = coord.commit_epoch.load(Ordering::Acquire);
                let h = self.required::<Header>(q.group.key(row(g, b'H'))).await?;
                (ep, h, None)
            }
        };
        if size > self.max_live_bytes.saturating_sub(header.value.live_bytes) {
            return Err(Error::OverLimit);
        }
        let id = Uuid::new_v4();
        let started = Instant::now();
        let mut data = input.clone();
        for name in ["Id", "QueueUrl", "DelaySeconds"] {
            data.as_object_mut().unwrap().remove(name);
        }
        data["SenderId"] = json!(sender);
        let pointer = self
            .log
            .append(q.stream, q.id, g, id, &data)
            .await
            .inspect_err(|_| {
                self.stats.payload_errors.fetch_add(1, Ordering::Relaxed);
                self.invalidate_stream_cache(q.id, q.stream);
            })?;
        self.stats.appends.fetch_add(1, Ordering::Relaxed);
        let mut response = attributes::sent(input);
        response["MessageId"] = json!(id);
        if dedup.is_none() {
            let item = SendItem {
                id,
                pointer,
                sender: sender.into(),
                tenant: input["MessageGroupId"].as_str().unwrap_or_default().into(),
                size,
                delay,
            };
            let seed_state = PrefetchedSend {
                epoch: epoch_before,
                header,
                default_tenant,
            };
            self.commit_standard_sends(q, g, started, vec![item], Some(initial), Some(seed_state))
                .await?;
            return Ok(response);
        }
        let _lock = coord.commit_lock.lock().await;
        let seed_guard = StdMutex::new(Some(initial));
        retry(|| async {
            let cached = seed_guard.lock().unwrap().take();
            let guard = match cached {
                Some(g) => g,
                None => self.guard(q).await?,
            };
            if guard.value.generation != g || started.elapsed() >= Duration::from_secs(30) {
                return Err(Error::ServiceUnavailable);
            }
            if size > guard.value.spec.maximum as u64 {
                return Err(Error::InvalidParameterValue);
            }
            let mut d = self.decision(q, &guard).await?;
            let mut out = response.clone();
            let sent = self.now()?;
            let fifo = if let Some(dedup) = &dedup {
                if input.get("MessageDeduplicationId").is_none() && !guard.value.spec.content_dedup
                {
                    return Err(Error::MissingParameter);
                }
                let key = replay::key(q, b'd', dedup);
                let old = self.get::<Replay<Value>>(key.clone()).await?;
                if let Some(hit) = &old
                    && hit.value.expires > sent
                {
                    return Ok(hit.value.result.clone());
                }
                let sequence = d.allocate_sequence(self).await?;
                out["SequenceNumber"] = json!(sequence.to_string());
                d.remember(key, old, out.clone(), sent)?;
                Some(Fifo {
                    sequence,
                    dedup: dedup.clone(),
                    lease_version: 0,
                })
            } else {
                None
            };
            d.h.value.live_bytes =
                d.h.value
                    .live_bytes
                    .checked_add(size)
                    .filter(|bytes| *bytes <= self.max_live_bytes)
                    .ok_or(Error::OverLimit)?;
            let delay = delay.unwrap_or(guard.value.spec.delay);
            let state = if delay == 0 || q.fifo() {
                State::Ready(d.h.value.next())
            } else {
                State::Delayed(sent + delay * 1000)
            };
            let m = Message {
                id,
                fifo,
                pointer: pointer.clone(),
                sender: sender.into(),
                tenant: input["MessageGroupId"].as_str().unwrap_or_default().into(),
                sent,
                size,
                state,
                count: 0,
                local_count: 0,
                source_arn: None,
                first: 0,
                start: 0,
                nonce: Uuid::nil(),
            };
            d.insert(&m, None)?;
            d.ops
                .push(put(q.group.key(index(g, b'T', sent, id)), &id, None)?);
            d.finish(self).await?;
            coord.note_commit();
            self.stats.published.fetch_add(1, Ordering::Relaxed);
            Ok(out)
        })
        .await
    }

    async fn scan_ready_tenant(
        &self,
        q: &Queue,
        g: u64,
        tenant: &str,
        max: usize,
    ) -> Result<Vec<(Key, partition_client::Record)>> {
        let coord = self.coordinator(q.id);
        let prefix = by_tenant(g, b'R', tenant);
        let floor = coord.floors.lock().unwrap().get_ready(g, tenant);
        let mut rows = if floor > 0 {
            let start = [prefix.as_slice(), &floor.to_be_bytes()].concat();
            self.rows_from(&q.group, &prefix, Some(&start), max).await?
        } else {
            self.rows(&q.group, &prefix, None, max).await?
        };
        if rows.is_empty() && floor > 0 {
            coord.floors.lock().unwrap().reset_ready(g, tenant);
            rows = self.rows(&q.group, &prefix, None, max).await?;
        }
        if let Some((first_key, _)) = rows.first()
            && let Some(bytes) = first_key.row.get(prefix.len()..prefix.len() + 8)
            && let Ok(arr) = <[u8; 8]>::try_from(bytes)
        {
            coord
                .floors
                .lock()
                .unwrap()
                .advance_ready(g, tenant, u64::from_be_bytes(arr));
        }
        Ok(rows)
    }

    async fn candidates(
        &self,
        q: &Queue,
        g: u64,
        max: usize,
        prefetched_turns: Option<Vec<(Key, partition_client::Record)>>,
    ) -> Result<Vec<(Key, u64, Uuid)>> {
        let turns = match prefetched_turns {
            Some(rows) => rows,
            None => self.scan_with_floor(q, g, b'P', max, true).await?,
        };
        if turns.is_empty() {
            return Ok(Vec::new());
        }
        let tenants = turns
            .iter()
            .map(|(_, v)| Version::<String>::decode(v).map(|t| t.value))
            .collect::<Result<Vec<_>>>()?;
        let ready_lists = try_join_all(
            tenants
                .iter()
                .map(|tenant| self.scan_ready_tenant(q, g, tenant, max)),
        )
        .await?;
        let mut buckets = Vec::with_capacity(ready_lists.len());
        for ready in ready_lists {
            if ready.is_empty() {
                return Err(Error::Conflict);
            }
            buckets.push(ready.into_iter());
        }
        let mut out = Vec::new();
        loop {
            let before = out.len();
            for bucket in &mut buckets {
                if let Some((k, v)) = bucket.next() {
                    let id = item_id(&k.row)?;
                    out.push((k, v.revision, id))
                }
                if out.len() == max {
                    return Ok(out);
                }
            }
            if out.len() == before {
                return Ok(out);
            }
        }
    }

    async fn erase(&self, d: &mut Decision<'_>, m: &Message, rev: u64) -> Result<()> {
        d.remove(m, rev)?;
        if let Some(fifo) = &m.fifo {
            d.forget_member(m, fifo.sequence, rev);
        }
        d.h.value.live_bytes =
            d.h.value
                .live_bytes
                .checked_sub(m.size)
                .ok_or(Error::Conflict)?;
        // `T` is written once with `M` and never modified; `check(Q)` + `put(H, rev)` +
        // `delete(M, rev)` atomically fence the erase so no separate `GET T` is required.
        let t = d.q.group.key(index(d.g, b'T', m.sent, m.id));
        d.ops.push(Mutation::delete(t));
        d.ops.push(delete(message(d.q, d.g, m.id), rev));
        Ok(())
    }

    #[cfg(test)]
    pub(crate) async fn ack(&self, q: &Queue, handle: &str, visibility: Option<u64>) -> Result<()> {
        self.ack_with_prefetch(q, None, handle, visibility).await
    }

    pub(crate) async fn ack_with_prefetch(
        &self,
        q: &Queue,
        prefetched: Option<Prefetched>,
        handle: &str,
        visibility: Option<u64>,
    ) -> Result<()> {
        let r: Receipt = self
            .tokens
            .receipt
            .verify(&q.group.partition.key, handle)
            .ok_or(Error::ReceiptHandleIsInvalid)?;
        if !q.fifo() && visibility.is_none() {
            return self.commit_standard_deletes(q, vec![r], prefetched).await;
        }
        let stale = || {
            if visibility.is_none() {
                Ok(())
            } else {
                Err(Error::MessageNotInflight)
            }
        };
        let coord = self.coordinator(q.id);
        let _lock = coord.commit_lock.lock().await;
        let seed_guard = StdMutex::new(prefetched.map(|p| p.guard));
        retry(|| async {
            let cached = seed_guard.lock().unwrap().take();
            let guard = match cached {
                Some(g) => g,
                None => self.guard(q).await?,
            };
            let mut d = self.decision(q, &guard).await?;
            if d.g != r.generation {
                return stale();
            }
            let Some(mut v) = self.get::<Message>(message(q, d.g, r.id)).await? else {
                return stale();
            };
            let now = self.now()?;
            let m = &mut v.value;
            let State::Leased(until) = m.state else {
                return stale();
            };
            if m.nonce != r.nonce
                || m.count != r.count
                || now >= until
                || m.sent <= guard.value.cutoff(now)
            {
                return stale();
            }
            if let Some(seconds) = visibility {
                if seconds > 43200 || now + seconds * 1000 > m.start + 43_200_000 {
                    return Err(Error::InvalidParameterValue);
                }
                if let Some(fifo) = &mut m.fifo {
                    fifo.lease_version += 1;
                }
                if now + seconds * 1000 == until {
                    let Some(fifo) = &m.fifo else {
                        return Ok(());
                    };
                    // Even a same-deadline visibility change invalidates the
                    // attempt. Rewrite all revision-coupled rows in place.
                    d.member(m, fifo.sequence, Some(v.rev))?;
                    d.ops.push(put(message(q, d.g, m.id), m, Some(v.rev))?);
                    d.ops
                        .push(put(q.group.key(position(d.g, m)), &m.count, Some(v.rev))?);
                    return d.finish(self).await;
                }
                d.remove(m, v.rev)?;
                m.state = if seconds == 0 {
                    State::Ready(d.h.value.next())
                } else {
                    State::Leased(now + seconds * 1000)
                };
                d.insert(m, Some(v.rev))?;
            } else {
                self.erase(&mut d, m, v.rev).await?
            }
            d.finish(self).await?;
            coord.note_commit();
            if visibility.is_some() {
                coord
                    .floors
                    .lock()
                    .unwrap()
                    .reset_tag(guard.value.generation, b'V');
            }
            Ok(())
        })
        .await
    }
}
