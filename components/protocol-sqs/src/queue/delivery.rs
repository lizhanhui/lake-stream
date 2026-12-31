use std::collections::BTreeMap;
use std::sync::atomic::Ordering;
use std::time::{Duration, Instant};

use broker_kv::{Key, Mutation};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use uuid::Uuid;

use super::{
    Guard, Header, Queue, Store,
    keys::row,
    payload::Pointer,
    store::{Version, check, delete, put, retry},
};
use crate::{Error, Result, attributes, server};

#[derive(Serialize, Deserialize, Clone, Copy, PartialEq)]
enum State {
    Ready(u64),
    Delayed(u64),
    Leased(u64),
}

#[derive(Serialize, Deserialize)]
struct Message {
    id: Uuid,
    pointer: Pointer,
    sender: String,
    tenant: String,
    sent: u64,
    size: u64,
    state: State,
    count: u64,
    first: u64,
    start: u64,
    nonce: Uuid,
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
        State::Ready(order) => [
            by_tenant(g, b'R', &m.tenant).as_slice(),
            &order.to_be_bytes(),
            m.id.as_bytes(),
        ]
        .concat(),
        State::Delayed(t) => index(g, b'D', t, m.id),
        State::Leased(t) => index(g, b'V', t, m.id),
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
}
impl Decision<'_> {
    fn count(&mut self, m: &Message, d: i64) -> Result<()> {
        let delta = self.deltas.entry(m.tenant.clone()).or_default();
        let count = match m.state {
            State::Ready(_) => {
                delta.0 += d;
                delta.2 |= d < 0;
                &mut self.h.value.ready
            }
            State::Delayed(_) => &mut self.h.value.delayed,
            State::Leased(_) => {
                delta.1 += d;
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
        self.ops.push(put(message(self.q, self.g, m.id), m, rev)?);
        self.ops
            .push(put(self.q.group.key(position(self.g, m)), &m.count, None)?);
        Ok(())
    }
    async fn finish(mut self, s: &Store) -> Result<()> {
        let group = &self.q.group;
        for (tenant, (ready, leased, served)) in self.deltas {
            if (ready, leased) == (0, 0) && !served {
                continue;
            }
            let key = group.key(by_tenant(self.g, b'F', &tenant));
            let old = s.get::<Tenant>(key.clone()).await?;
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
                let k = group.key(turn(self.g, &tenant, old_turn));
                let v = s.required::<String>(k.clone()).await?;
                self.ops.push(delete(k, v.rev));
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
        Ok(Decision {
            q,
            g,
            h,
            ops: vec![check(q.group.key(b"Q"), guard.rev)],
            deltas: BTreeMap::new(),
        })
    }
    pub(crate) async fn send(&self, q: &Queue, input: &Value, sender: &str) -> Result<Value> {
        let size = attributes::validate(input)?;
        let delay = input
            .get("DelaySeconds")
            .map(|n| {
                n.as_u64()
                    .filter(|d| *d <= 900)
                    .ok_or(Error::InvalidParameterValue)
            })
            .transpose()?;
        let initial = self.current(q).await?;
        if size > initial.spec.maximum {
            return Err(Error::InvalidParameterValue);
        }
        let g = initial.generation;
        if g != q.generation {
            return Err(Error::ServiceUnavailable);
        }
        let size = size as u64;
        // Decline a full queue before appending, then enforce again in the
        // publication CAS. Storage shares follow the directory quota slots.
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
            })?;
        self.stats.appends.fetch_add(1, Ordering::Relaxed);
        retry(|| async {
            let guard = self.guard(q).await?;
            if guard.value.generation != g || started.elapsed() >= Duration::from_secs(30) {
                return Err(Error::ServiceUnavailable);
            }
            if size > guard.value.spec.maximum as u64 {
                return Err(Error::InvalidParameterValue);
            }
            let mut d = self.decision(q, &guard).await?;
            d.h.value.live_bytes =
                d.h.value
                    .live_bytes
                    .checked_add(size)
                    .filter(|bytes| *bytes <= self.max_live_bytes)
                    .ok_or(Error::OverLimit)?;
            let sent = self.now()?;
            let delay = delay.unwrap_or(guard.value.spec.delay);
            let state = if delay == 0 {
                State::Ready(d.h.value.next())
            } else {
                State::Delayed(sent + delay * 1000)
            };
            let m = Message {
                id,
                pointer: pointer.clone(),
                sender: sender.into(),
                tenant: input["MessageGroupId"].as_str().unwrap_or_default().into(),
                sent,
                size,
                state,
                count: 0,
                first: 0,
                start: 0,
                nonce: Uuid::nil(),
            };
            d.insert(&m, None)?;
            d.ops
                .push(put(q.group.key(index(g, b'T', sent, id)), &id, None)?);
            d.finish(self).await
        })
        .await?;
        self.stats.published.fetch_add(1, Ordering::Relaxed);
        let mut out = attributes::sent(input);
        out["MessageId"] = json!(id);
        Ok(out)
    }

    async fn candidates(&self, q: &Queue, g: u64, max: usize) -> Result<Vec<(Key, u64)>> {
        let mut buckets = Vec::new();
        for (_, v) in self.rows(&q.group, &row(g, b'P'), None, max).await? {
            let tenant = Version::<String>::decode(&v)?.value;
            let prefix = by_tenant(g, b'R', &tenant);
            let ready = self.rows(&q.group, &prefix, None, max).await?;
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
                    out.push((k, v.revision))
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

    pub(crate) async fn claim(
        &self,
        q: &Queue,
        input: &Value,
        max: usize,
        visibility: Option<u64>,
    ) -> Result<Vec<Value>> {
        retry(|| async {
            self.drain(q, 32).await?;
            let guard = self.guard(q).await?;
            if guard.value.generation != q.generation {
                return Ok(Vec::new());
            }
            let visibility = visibility.unwrap_or(guard.value.spec.visibility);
            let mut d = self.decision(q, &guard).await?;
            let max = max.min(self.max_in_flight.saturating_sub(d.h.value.leased as usize));
            if max == 0 {
                return Err(Error::OverLimit);
            }
            let mut selected = Vec::new();
            let mut budget = 0;
            for (k, rev) in self.candidates(q, d.g, max).await? {
                let id = item_id(&k.row)?;
                let record = self.required::<Message>(message(q, d.g, id)).await?;
                let m = record.value;
                if record.rev != rev
                    || m.id != id
                    || position(d.g, &m) != k.row
                    || m.sent <= guard.value.cutoff(self.now()?)
                {
                    return Err(Error::Conflict);
                }
                let bytes = budget + m.pointer.length * 8 + 65536;
                if !selected.is_empty() && bytes > 24 * 1024 * 1024 {
                    break;
                }
                server::reserve_response(bytes)?;
                budget = bytes;
                let data = self
                    .log
                    .read(q.stream, q.id, d.g, id, &m.pointer)
                    .await
                    .inspect_err(|_| {
                        self.stats.payload_errors.fetch_add(1, Ordering::Relaxed);
                    })?;
                selected.push((m, rev, data));
            }
            if selected.is_empty() {
                return Ok(Vec::new());
            }
            let mut out = Vec::new();
            let now = self.now()?;
            let deadline = now + visibility * 1000;
            for (mut m, rev, data) in selected {
                if m.sent <= guard.value.cutoff(now) {
                    return Err(Error::Conflict);
                }
                d.remove(&m, rev)?;
                m.nonce = Uuid::new_v4();
                m.count += 1;
                m.start = now;
                if m.count == 1 {
                    m.first = now
                }
                m.state = if visibility == 0 {
                    State::Ready(d.h.value.next())
                } else {
                    State::Leased(deadline)
                };
                d.insert(&m, Some(rev))?;
                let receipt = Receipt {
                    generation: d.g,
                    id: m.id,
                    count: m.count,
                    nonce: m.nonce,
                };
                let handle = self
                    .tokens
                    .receipt
                    .issue(&q.group.partition.key, &receipt)?;
                let system = BTreeMap::from([
                    ("SenderId".into(), m.sender),
                    ("SentTimestamp".into(), m.sent.to_string()),
                    ("ApproximateReceiveCount".into(), m.count.to_string()),
                    (
                        "ApproximateFirstReceiveTimestamp".into(),
                        m.first.to_string(),
                    ),
                ]);
                let mut item = attributes::received(input, &data, system);
                item["MessageId"] = json!(m.id);
                item["ReceiptHandle"] = json!(handle);
                out.push(item);
            }
            d.finish(self).await?;
            if visibility > 0 && self.now()? >= deadline {
                return Err(Error::ServiceUnavailable);
            }
            Ok(out)
        })
        .await
    }

    async fn erase(&self, d: &mut Decision<'_>, m: &Message, rev: u64) -> Result<()> {
        d.remove(m, rev)?;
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

    pub(crate) async fn ack(&self, q: &Queue, handle: &str, visibility: Option<u64>) -> Result<()> {
        let r: Receipt = self
            .tokens
            .receipt
            .verify(&q.group.partition.key, handle)
            .ok_or(Error::ReceiptHandleIsInvalid)?;
        let stale = || {
            if visibility.is_none() {
                Ok(())
            } else {
                Err(Error::MessageNotInflight)
            }
        };
        retry(|| async {
            let guard = self.guard(q).await?;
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
                if now + seconds * 1000 == until {
                    return Ok(());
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
            d.finish(self).await
        })
        .await
    }

    pub(super) async fn drain(&self, q: &Queue, limit: usize) -> Result<()> {
        for _ in 0..limit {
            let guard = self.guard(q).await?;
            let g = guard.value.generation;
            let now = self.now()?;
            let mut found = false;
            for tag in *b"TDV" {
                let p = row(g, tag);
                let Some((key, _)) = self.rows(&q.group, &p, None, 1).await?.pop() else {
                    continue;
                };
                let due = key
                    .row
                    .get(p.len()..p.len() + 8)
                    .ok_or(Error::ServiceUnavailable)?;
                let due = u64::from_be_bytes(due.try_into().unwrap());
                let cutoff = if tag == b'T' {
                    guard.value.cutoff(now)
                } else {
                    now.saturating_sub(500)
                };
                if due > cutoff {
                    continue;
                }
                let mut d = self.decision(q, &guard).await?;
                let id = item_id(&key.row)?;
                let mut v = self.required::<Message>(message(q, g, id)).await?;
                let m = &mut v.value;
                if m.id != id || (tag != b'T' && position(g, m) != key.row) {
                    return Err(Error::Conflict);
                }
                if m.sent <= guard.value.cutoff(now) {
                    self.erase(&mut d, m, v.rev).await?
                } else if tag != b'T' {
                    d.remove(m, v.rev)?;
                    m.state = State::Ready(d.h.value.next());
                    d.insert(m, Some(v.rev))?
                } else {
                    return Err(Error::ServiceUnavailable);
                }
                d.finish(self).await?;
                self.stats.timers.fetch_add(1, Ordering::Relaxed);
                self.stats
                    .timer_lag_ms
                    .store(cutoff - due, Ordering::Relaxed);
                found = true;
                break;
            }
            if !found {
                return Ok(());
            }
        }
        Ok(())
    }
}
