mod batch;
mod claim;
mod fifo;
mod replay;
mod transfer;

use std::collections::BTreeMap;
use std::sync::{Mutex as StdMutex, atomic::Ordering};
use std::time::{Duration, Instant};

use broker_kv::{Key, Mutation};
use futures_util::future::try_join_all;
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use uuid::Uuid;

pub(super) use self::batch::QueueCoordinator;
use self::batch::SendItem;
use self::replay::Replay;
use super::{
    Guard, Header, Queue, Store,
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
struct Tenant {
    ready: u64,
    leased: u64,
    turn: u64,
}

fn index(g: u64, tag: u8, time: u64, id: Uuid) -> Vec<u8> {
    [row(g, tag).as_slice(), &time.to_be_bytes(), id.as_bytes()].concat()
}
fn by_tenant(g: u64, tag: u8, tenant: &str) -> Vec<u8> {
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
        }
    }

    pub(super) fn record_turn_revs(&mut self, rows: &[(Key, broker_kv::Record)]) {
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
        let tenant_records = if active_deltas.is_empty() {
            Vec::new()
        } else {
            let keys = active_deltas
                .iter()
                .map(|(tenant, _)| group.key(by_tenant(self.g, b'F', tenant)));
            s.get_many::<Tenant>(keys).await?
        };
        for ((tenant, (ready, leased, served)), old) in
            active_deltas.into_iter().zip(tenant_records)
        {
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
        self.send_with_guard(q, None, input, sender).await
    }

    pub(crate) async fn send_with_guard(
        &self,
        q: &Queue,
        initial_guard: Option<Version<Guard>>,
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
        let initial = match initial_guard {
            Some(g) => g,
            None => self.guard(q).await?,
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
        let epoch_before = coord.commit_epoch.load(Ordering::Acquire);
        let header = self.required::<Header>(q.group.key(row(g, b'H'))).await?;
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
            self.commit_standard_sends(
                q,
                g,
                started,
                vec![item],
                Some(initial),
                Some((epoch_before, header)),
            )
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
    ) -> Result<Vec<(Key, broker_kv::Record)>> {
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
        prefetched_turns: Option<Vec<(Key, broker_kv::Record)>>,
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
        let t = d.q.group.key(index(d.g, b'T', m.sent, m.id));
        let entry = self.required::<Uuid>(t.clone()).await?;
        if entry.value != m.id {
            return Err(Error::ServiceUnavailable);
        }
        d.ops.push(delete(t, entry.rev));
        d.ops.push(delete(message(d.q, d.g, m.id), rev));
        Ok(())
    }

    #[cfg(test)]
    pub(crate) async fn ack(&self, q: &Queue, handle: &str, visibility: Option<u64>) -> Result<()> {
        self.ack_with_guard(q, None, handle, visibility).await
    }

    pub(crate) async fn ack_with_guard(
        &self,
        q: &Queue,
        initial_guard: Option<Version<Guard>>,
        handle: &str,
        visibility: Option<u64>,
    ) -> Result<()> {
        let r: Receipt = self
            .tokens
            .receipt
            .verify(&q.group.partition.key, handle)
            .ok_or(Error::ReceiptHandleIsInvalid)?;
        if !q.fifo() && visibility.is_none() {
            return self
                .commit_standard_deletes(q, vec![r], initial_guard)
                .await;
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
        let seed_guard = StdMutex::new(initial_guard);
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

    async fn scan_with_floor(
        &self,
        q: &Queue,
        g: u64,
        tag: u8,
        items: usize,
        expect_non_empty: bool,
    ) -> Result<Vec<(Key, broker_kv::Record)>> {
        let coord = self.coordinator(q.id);
        let prefix = row(g, tag);
        let floor = coord.floors.lock().unwrap().get_tag(g, tag);
        let mut rows = if floor > 0 {
            let start = [prefix.as_slice(), &floor.to_be_bytes()].concat();
            self.rows_from(&q.group, &prefix, Some(&start), items)
                .await?
        } else {
            self.rows(&q.group, &prefix, None, items).await?
        };
        if rows.is_empty() && floor > 0 && expect_non_empty {
            coord.floors.lock().unwrap().reset_tag(g, tag);
            rows = self.rows(&q.group, &prefix, None, items).await?;
        }
        Ok(rows)
    }

    /// Check `T`, `D`, and `V` timer heads concurrently (up to `max_timers` rows per scan),
    /// skipping empty indices based on `h` and seeking past deleted SlateDB tombstones via
    /// monotonic per-queue scan floors. When `prefetch_turns` is `Some(max)`, also overlaps
    /// the Standard `P` scan into the same network round-trip.
    pub(super) async fn check_timers_and_prefetch_turns(
        &self,
        q: &Queue,
        guard: &Version<Guard>,
        h: &Header,
        max_timers: usize,
        prefetch_turns: Option<usize>,
    ) -> Result<(
        Option<(u8, Vec<(Key, u64, u64)>)>,
        Option<Vec<(Key, broker_kv::Record)>>,
    )> {
        let g = guard.value.generation;
        let now = self.now()?;
        let scan_n = if q.fifo() { 1 } else { max_timers.clamp(1, 32) };
        let need_t = h.ready + h.delayed + h.leased > 0;
        let need_d = h.delayed > 0;
        let need_v = h.leased > 0;
        let t_fut = async {
            if need_t {
                self.scan_with_floor(q, g, b'T', scan_n, true).await
            } else {
                Ok(Vec::new())
            }
        };
        let d_fut = async {
            if need_d {
                self.scan_with_floor(q, g, b'D', scan_n, true).await
            } else {
                Ok(Vec::new())
            }
        };
        let v_fut = async {
            if need_v {
                self.scan_with_floor(q, g, b'V', scan_n, true).await
            } else {
                Ok(Vec::new())
            }
        };
        let p_fut = async {
            if let Some(max) = prefetch_turns {
                Ok(Some(
                    self.scan_with_floor(q, g, b'P', max, h.ready > 0).await?,
                ))
            } else {
                Ok(None)
            }
        };
        let (t_rows, d_rows, v_rows, turns) = tokio::try_join!(t_fut, d_fut, v_fut, p_fut)?;

        // Update monotonic tombstone-skipping scan floors safely bounded by clock sync margin.
        let coord = self.coordinator(q.id);
        {
            let mut floors = coord.floors.lock().unwrap();
            let safe_now = now.saturating_sub(1_000);
            for (tag, needed, rows) in [
                (b'T', need_t, &t_rows),
                (b'D', need_d, &d_rows),
                (b'V', need_v, &v_rows),
            ] {
                if !needed {
                    floors.advance_tag(g, tag, safe_now);
                    continue;
                }
                let p_len = row(g, tag).len();
                if let Some((first_key, _)) = rows.first()
                    && let Some(bytes) = first_key.row.get(p_len..p_len + 8)
                    && let Ok(arr) = <[u8; 8]>::try_from(bytes)
                {
                    let first_ts = u64::from_be_bytes(arr);
                    floors.advance_tag(g, tag, first_ts.min(safe_now));
                } else {
                    floors.advance_tag(g, tag, safe_now);
                }
            }
            if let Some(p_rows) = &turns
                && let Some((first_key, _)) = p_rows.first()
            {
                let p_len = row(g, b'P').len();
                if let Some(bytes) = first_key.row.get(p_len..p_len + 8)
                    && let Ok(arr) = <[u8; 8]>::try_from(bytes)
                {
                    let first_turn = u64::from_be_bytes(arr);
                    floors.advance_tag(g, b'P', first_turn.saturating_sub(65));
                }
            }
        }

        for (tag, rows) in [(b'T', t_rows), (b'D', d_rows), (b'V', v_rows)] {
            if rows.is_empty() {
                continue;
            }
            let p_len = row(g, tag).len();
            let cutoff = if tag == b'T' {
                guard.value.cutoff(now)
            } else {
                now.saturating_sub(500)
            };
            let mut due_items = Vec::new();
            for (key, rec) in rows {
                let due = key
                    .row
                    .get(p_len..p_len + 8)
                    .ok_or(Error::ServiceUnavailable)?;
                let due = u64::from_be_bytes(due.try_into().unwrap());
                if due > cutoff {
                    break;
                }
                due_items.push((key, rec.revision, cutoff - due));
            }
            if !due_items.is_empty() {
                return Ok((Some((tag, due_items)), None));
            }
        }
        Ok((None, turns))
    }

    /// Execute a batch of due timers for one tag (`T`, `D`, or `V`) in a single atomic
    /// `Decision` commit (up to 32 Standard timers per WAL write, or 1 for FIFO / outbox).
    pub(super) async fn execute_due_timers(
        &self,
        q: &Queue,
        guard: &Version<Guard>,
        h: Version<Header>,
        tag: u8,
        due_items: Vec<(Key, u64, u64)>,
    ) -> Result<usize> {
        let g = guard.value.generation;
        let now = self.now()?;
        let cutoff = guard.value.cutoff(now);
        let ids: Vec<Uuid> = due_items
            .iter()
            .map(|(k, _, _)| item_id(&k.row))
            .collect::<Result<Vec<_>>>()?;
        let msg_records = self
            .get_many::<Message>(ids.iter().map(|id| message(q, g, *id)))
            .await?;

        let mut d = Decision::from_header(q, guard, h);
        let mut applied = 0usize;
        let mut last_lag = 0u64;
        let mut resume_outbox_id = None;
        for (((key, row_rev, lag), id), rec) in due_items.into_iter().zip(ids).zip(msg_records) {
            let mut v = rec.ok_or(Error::Conflict)?;
            let m = &mut v.value;
            if m.id != id || (tag != b'T' && position(g, m) != key.row) {
                return Err(Error::Conflict);
            }
            if let State::Moving(outbox_id) = m.state {
                resume_outbox_id = Some(outbox_id);
                break;
            }
            if m.sent <= cutoff {
                if tag == b'T' {
                    d.remove(m, v.rev)?;
                    if let Some(fifo) = &m.fifo {
                        d.forget_member(m, fifo.sequence, v.rev);
                    }
                    d.h.value.live_bytes =
                        d.h.value
                            .live_bytes
                            .checked_sub(m.size)
                            .ok_or(Error::Conflict)?;
                    d.ops.push(delete(key, row_rev));
                    d.ops.push(delete(message(q, g, m.id), v.rev));
                } else {
                    self.erase(&mut d, m, v.rev).await?;
                }
            } else if tag != b'T' {
                d.remove(m, v.rev)?;
                m.state = State::Ready(d.h.value.next());
                d.insert(m, Some(v.rev))?;
            } else {
                return Err(Error::ServiceUnavailable);
            }
            applied += 1;
            last_lag = lag;
            if q.fifo() {
                break;
            }
        }
        if applied > 0 {
            d.finish(self).await?;
            self.coordinator(q.id).note_commit();
            self.stats
                .timers
                .fetch_add(applied as u64, Ordering::Relaxed);
            self.stats.timer_lag_ms.store(last_lag, Ordering::Relaxed);
            return Ok(applied);
        }
        if let Some(outbox_id) = resume_outbox_id {
            self.resume_outbox(q, outbox_id).await?;
            return Ok(1);
        }
        Ok(0)
    }

    pub(super) async fn drain(&self, q: &Queue, limit: usize) -> Result<()> {
        let mut remaining = limit;
        while remaining > 0 {
            let guard = self.guard(q).await?;
            let g = guard.value.generation;
            let h = self.required::<Header>(q.group.key(row(g, b'H'))).await?;
            let (due, _) = self
                .check_timers_and_prefetch_turns(q, &guard, &h.value, remaining, None)
                .await?;
            let Some((tag, due_items)) = due else {
                return Ok(());
            };
            let done = self
                .execute_due_timers(q, &guard, h, tag, due_items)
                .await?;
            if done == 0 {
                return Ok(());
            }
            remaining = remaining.saturating_sub(done);
        }
        Ok(())
    }
}
