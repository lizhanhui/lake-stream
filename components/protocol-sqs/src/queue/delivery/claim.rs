use std::collections::BTreeMap;
use std::sync::{Mutex as StdMutex, atomic::Ordering};

use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use uuid::Uuid;

use super::{
    Decision, Guard, Header, Message, Prefetched, Queue, Receipt, Replay, State, Store, Tenant,
    Version, by_tenant, check, fifo, message, position, replay, retry, row,
};
use crate::{Error, Result, attributes, server};

#[derive(Serialize, Deserialize)]
struct Attempt {
    generation: u64,
    fingerprint: [u8; 32],
    visibility: u64,
    leases: Vec<Lease>,
}

#[derive(Serialize, Deserialize)]
struct Lease {
    id: Uuid,
    nonce: Uuid,
    version: u64,
    handle: String,
}

fn fingerprint(input: &Value, max: usize, visibility: Option<u64>) -> [u8; 32] {
    // Queue incarnation and attempt ID already scope the key. Hash only the
    // modeled receive options, independent of JSON field order or wire codec.
    let options = (
        max,
        visibility,
        &input["WaitTimeSeconds"],
        &input["AttributeNames"],
        &input["MessageSystemAttributeNames"],
        &input["MessageAttributeNames"],
    );
    Sha256::digest(serde_json::to_vec(&options).expect("JSON options")).into()
}

impl Message {
    fn render(self, input: &Value, data: &Value, handle: String) -> Value {
        let mut system = BTreeMap::from([
            ("SenderId".into(), self.sender),
            ("SentTimestamp".into(), self.sent.to_string()),
            ("ApproximateReceiveCount".into(), self.count.to_string()),
            (
                "ApproximateFirstReceiveTimestamp".into(),
                self.first.to_string(),
            ),
        ]);
        if let Some(arn) = self.source_arn {
            system.insert("DeadLetterQueueSourceArn".into(), arn);
        }
        if let Some(fifo) = self.fifo {
            system.insert("SequenceNumber".into(), fifo.sequence.to_string());
            system.insert("MessageDeduplicationId".into(), fifo.dedup);
        }
        let mut item = attributes::received(input, data, system);
        item["MessageId"] = json!(self.id);
        item["ReceiptHandle"] = json!(handle);
        item
    }

    fn charge(&self, budget: usize, xml: bool) -> usize {
        if xml {
            budget + self.pointer.length * 8 + 65536
        } else {
            budget + self.pointer.length * 2 + 16384
        }
    }
}

impl Store {
    async fn read_claim(&self, q: &Queue, m: &Message, budget: usize) -> Result<Value> {
        server::reserve_response(budget)?;
        self.log
            .read(q.stream, q.id, q.generation, m.id, &m.pointer)
            .await
            .inspect_err(|_| {
                self.stats.payload_errors.fetch_add(1, Ordering::Relaxed);
                self.invalidate_stream_cache(q.id, q.stream);
            })
    }

    async fn read_payloads(&self, q: &Queue, chosen: &[(Message, u64)]) -> Result<Vec<Value>> {
        let items: Vec<(Uuid, &super::Pointer)> =
            chosen.iter().map(|(m, _)| (m.id, &m.pointer)).collect();
        self.log
            .read_batch(q.stream, q.id, q.generation, &items)
            .await
            .inspect_err(|_| {
                self.stats.payload_errors.fetch_add(1, Ordering::Relaxed);
                self.invalidate_stream_cache(q.id, q.stream);
            })
    }

    async fn read_claimed_payloads(
        &self,
        q: &Queue,
        claimed: &[(Message, String)],
    ) -> Result<Vec<Value>> {
        let items: Vec<(Uuid, &super::Pointer)> =
            claimed.iter().map(|(m, _)| (m.id, &m.pointer)).collect();
        self.log
            .read_batch(q.stream, q.id, q.generation, &items)
            .await
            .inspect_err(|_| {
                self.stats.payload_errors.fetch_add(1, Ordering::Relaxed);
                self.invalidate_stream_cache(q.id, q.stream);
            })
    }

    async fn replay_attempt(
        &self,
        mut d: Decision<'_>,
        guard: &Guard,
        input: &Value,
        attempt: &Attempt,
    ) -> Result<Vec<Value>> {
        let mut selected = Vec::new();
        let mut budget = 0;
        for lease in &attempt.leases {
            let v = self
                .get::<Message>(message(d.q, d.g, lease.id))
                .await?
                .ok_or(Error::InvalidParameterValue)?;
            let m = v.value;
            if m.id != lease.id
                || m.nonce != lease.nonce
                || m.fifo
                    .as_ref()
                    .is_none_or(|f| f.lease_version != lease.version)
            {
                return Err(Error::InvalidParameterValue);
            }
            budget = m.charge(budget, true);
            let data = self.read_claim(d.q, &m, budget).await?;
            selected.push((m, v.rev, data, lease.handle.clone()));
        }
        let now = self.now()?;
        let mut earliest = u64::MAX;
        let mut out = Vec::new();
        for (mut m, rev, data, handle) in selected {
            if m.sent <= guard.cutoff(now) {
                return Err(Error::InvalidParameterValue);
            }
            match m.state {
                State::Leased(until) if until > now && attempt.visibility > 0 => {
                    let deadline = (now + attempt.visibility * 1000).min(m.start + 43_200_000);
                    earliest = earliest.min(deadline);
                    if deadline != until {
                        d.remove(&m, rev)?;
                        m.state = State::Leased(deadline);
                        d.insert(&m, Some(rev))?;
                    }
                }
                State::Ready(_) if attempt.visibility == 0 => (),
                _ => return Err(Error::InvalidParameterValue),
            }
            out.push(m.render(input, &data, handle));
        }
        // H fences concurrent deletes and visibility changes even when a
        // same-millisecond retry leaves every deadline unchanged.
        d.finish(self).await?;
        if self.now()? >= earliest {
            return Err(Error::ServiceUnavailable);
        }
        Ok(out)
    }

    #[cfg(test)]
    pub(crate) async fn claim(
        &self,
        q: &Queue,
        input: &Value,
        max: usize,
        visibility: Option<u64>,
    ) -> Result<Vec<Value>> {
        Ok(self
            .poll_claim(q, input, max, visibility, true)
            .await?
            .expect("final check"))
    }

    // None means park again. An empty successful response, including a
    // replayed empty attempt, must never be mistaken for another poll.
    #[cfg(test)]
    pub(crate) async fn poll_claim(
        &self,
        q: &Queue,
        input: &Value,
        max: usize,
        visibility: Option<u64>,
        final_check: bool,
    ) -> Result<Option<Vec<Value>>> {
        self.poll_claim_with_prefetch(q, None, input, max, visibility, final_check, false)
            .await
    }

    #[allow(clippy::too_many_arguments)]
    pub(crate) async fn poll_claim_with_prefetch(
        &self,
        q: &Queue,
        prefetched: Option<Prefetched>,
        input: &Value,
        max: usize,
        visibility: Option<u64>,
        final_check: bool,
        xml: bool,
    ) -> Result<Option<Vec<Value>>> {
        let key = input
            .get("ReceiveRequestAttemptId")
            .map(attributes::valid_id)
            .transpose()?
            .map(|id| replay::key(q, b'a', id));
        if key.is_some() && !q.fifo() {
            return Err(Error::InvalidParameterValue);
        }
        let fingerprint = key.as_ref().map(|_| fingerprint(input, max, visibility));
        enum ClaimOutcome {
            Ready(Option<Vec<Value>>),
            DeferredPayloads {
                claimed: Vec<(Message, String)>,
                deadline: u64,
                visibility: u64,
            },
        }

        let coord = self.coordinator(q.id);
        let outcome = {
            let _lock = coord.commit_lock.lock().await;
            let (seed_guard, seed_header, seed_tenant) = match prefetched {
                Some(p) if coord.commit_epoch.load(Ordering::Acquire) == p.epoch => {
                    (Some(p.guard), p.header, p.default_tenant)
                }
                Some(p) => (Some(p.guard), None, None),
                None => (None, None, None),
            };
            let seed_guard = StdMutex::new(seed_guard);
            let seed_header = StdMutex::new(seed_header);
            let seed_tenant = StdMutex::new(seed_tenant);
            retry(|| async {
                let cached_g = seed_guard.lock().unwrap().take();
                let cached_h = seed_header.lock().unwrap().take();
                let mut cached_t = seed_tenant.lock().unwrap().take();
                let (mut guard, mut h) = match (cached_g, cached_h) {
                    (Some(g), Some(h)) => (g, h),
                    (Some(g), None) => {
                        let gen_id = g.value.generation;
                        let keys = [
                            q.group.key(row(gen_id, b'H')),
                            q.group.key(by_tenant(gen_id, b'F', "")),
                        ];
                        let recs = self.get_raw_many(&keys).await?;
                        let h = recs[0]
                            .as_ref()
                            .map(Version::<Header>::decode)
                            .transpose()?
                            .ok_or(Error::Conflict)?;
                        cached_t = Some(
                            recs[1]
                                .as_ref()
                                .map(Version::<Tenant>::decode)
                                .transpose()?,
                        );
                        (g, h)
                    }
                    _ => {
                        let g = self.guard(q).await?;
                        let gen_id = g.value.generation;
                        let keys = [
                            q.group.key(row(gen_id, b'H')),
                            q.group.key(by_tenant(gen_id, b'F', "")),
                        ];
                        let recs = self.get_raw_many(&keys).await?;
                        let h = recs[0]
                            .as_ref()
                            .map(Version::<Header>::decode)
                            .transpose()?
                            .ok_or(Error::Conflict)?;
                        cached_t = Some(
                            recs[1]
                                .as_ref()
                                .map(Version::<Tenant>::decode)
                                .transpose()?,
                        );
                        (g, h)
                    }
                };
                let mut prefetched_turns = None;
                let mut drain_budget = 64usize;
                while drain_budget > 0 {
                    let want_turns = if !q.fifo() && h.value.ready > 0 {
                        let cap =
                            max.min(self.max_in_flight.saturating_sub(h.value.leased as usize));
                        (cap > 0).then_some(cap)
                    } else {
                        None
                    };
                    let (due, turns) = self
                        .check_timers_and_prefetch_turns(
                            q,
                            &guard,
                            &h.value,
                            drain_budget,
                            want_turns,
                        )
                        .await?;
                    let Some((tag, due_items)) = due else {
                        prefetched_turns = turns;
                        break;
                    };
                    let done = self
                        .execute_due_timers(q, &guard, h, tag, due_items)
                        .await?;
                    drain_budget = drain_budget.saturating_sub(done.max(1));
                    cached_t = None;
                    guard = self.guard(q).await?;
                    h = self
                        .required::<Header>(q.group.key(row(guard.value.generation, b'H')))
                        .await?;
                    if drain_budget == 0 {
                        prefetched_turns = None;
                    }
                }
                if guard.value.generation != q.generation {
                    return Ok(ClaimOutcome::Ready(Some(Vec::new())));
                }
                let mut d = Decision::from_header(q, &guard, h);
                if let Some(t) = cached_t {
                    d.record_tenant(String::new(), t);
                }
                if let Some(turns) = &prefetched_turns {
                    d.record_turn_revs(turns);
                }
                let old = if let Some(key) = &key {
                    let old = self.get::<Replay<Attempt>>(key.clone()).await?;
                    if let Some(record) = &old
                        && record.value.expires > self.now()?
                    {
                        let attempt = &record.value.result;
                        if attempt.generation != d.g || Some(attempt.fingerprint) != fingerprint {
                            return Err(Error::InvalidParameterValue);
                        }
                        d.ops.push(check(key.clone(), record.rev));
                        return self
                            .replay_attempt(d, &guard.value, input, attempt)
                            .await
                            .map(|v| ClaimOutcome::Ready(Some(v)));
                    }
                    old
                } else {
                    None
                };
                let visibility = visibility.unwrap_or(guard.value.spec.visibility);
                let max = max.min(self.max_in_flight.saturating_sub(d.h.value.leased as usize));
                let candidates = if max == 0 {
                    if !q.fifo() {
                        return Err(Error::OverLimit);
                    }
                    Vec::new()
                } else if q.fifo() {
                    self.fifo_candidates(q, &guard.value, max).await?
                } else if d.h.value.ready == 0 {
                    Vec::new()
                } else {
                    self.candidates(q, d.g, max, prefetched_turns).await?
                };
                let msg_records = if candidates.is_empty() {
                    Vec::new()
                } else {
                    let keys = candidates.iter().map(|(_, _, id)| message(q, d.g, *id));
                    self.get_many::<Message>(keys).await?
                };
                let mut chosen = Vec::with_capacity(candidates.len());
                let mut budget = 0usize;
                for ((k, rev, id), rec) in candidates.into_iter().zip(msg_records) {
                    let record = rec.ok_or(Error::Conflict)?;
                    let m = record.value;
                    let expected = match &m.fifo {
                        Some(meta) if q.fifo() => fifo::membership(d.g, &m, meta.sequence),
                        None if !q.fifo() => position(d.g, &m),
                        _ => return Err(Error::ServiceUnavailable),
                    };
                    if record.rev != rev
                        || m.id != id
                        || !matches!(m.state, State::Ready(_))
                        || expected != k.row
                        || m.sent <= guard.value.cutoff(self.now()?)
                    {
                        return Err(Error::Conflict);
                    }
                    if let Some(route) = &guard.value.spec.policies.route
                        && m.local_count >= route.max_receive_count
                    {
                        // Never skip over a poison member in a FIFO window. Return
                        // a selected prefix first; only move an unresolved head.
                        if !chosen.is_empty() {
                            break;
                        }
                        if final_check && let (Some(key), Some(fingerprint)) = (&key, fingerprint) {
                            let attempt = Attempt {
                                generation: d.g,
                                fingerprint,
                                visibility,
                                leases: Vec::new(),
                            };
                            d.remember(key.clone(), old, attempt, self.now()?)?;
                        }
                        self.start_transfer(d, &guard.value, m, rev).await?;
                        return Ok(ClaimOutcome::Ready(final_check.then(Vec::new)));
                    }
                    let bytes = m.charge(budget, xml);
                    if !chosen.is_empty() && bytes > 24 * 1024 * 1024 {
                        break;
                    }
                    budget = bytes;
                    chosen.push((m, rev));
                }
                if !chosen.is_empty() {
                    server::reserve_response(budget)?;
                }
                if chosen.is_empty() {
                    if !final_check {
                        return Ok(ClaimOutcome::Ready(None));
                    }
                    if key.is_none() {
                        return Ok(ClaimOutcome::Ready(Some(Vec::new())));
                    }
                }
                // For 1-attempt DLQs, keep pre-commit payload reads so a transient ExtentNode read
                // outage cannot increment receive_count into an immediate DLQ redrive. For all other
                // queues, commit the lease first and read immutable payloads AFTER releasing
                // `coord.commit_lock`, cutting queue lock hold time by 25-40%.
                let pre_read_payloads = guard
                    .value
                    .spec
                    .policies
                    .route
                    .as_ref()
                    .is_some_and(|r| r.max_receive_count <= 1);
                let preloaded: Option<Vec<Value>> = if pre_read_payloads && !chosen.is_empty() {
                    Some(self.read_payloads(q, &chosen).await?)
                } else {
                    None
                };
                let mut out =
                    Vec::with_capacity(if preloaded.is_some() { chosen.len() } else { 0 });
                let mut claimed =
                    Vec::with_capacity(if preloaded.is_none() { chosen.len() } else { 0 });
                let mut leases = Vec::new();
                let mut max_claimed_orders: BTreeMap<String, u64> = BTreeMap::new();
                let now = self.now()?;
                let deadline = now + visibility * 1000;
                let mut preloaded_iter = preloaded.into_iter().flatten();
                for (mut m, rev) in chosen {
                    if m.sent <= guard.value.cutoff(now) {
                        return Err(Error::Conflict);
                    }
                    if !q.fifo()
                        && visibility > 0
                        && let State::Ready(order) = m.state
                    {
                        let slot = max_claimed_orders.entry(m.tenant.clone()).or_insert(0);
                        *slot = (*slot).max(order);
                    }
                    d.remove(&m, rev)?;
                    m.nonce = Uuid::new_v4();
                    m.count += 1;
                    m.local_count += 1;
                    m.start = now;
                    if m.count == 1 {
                        m.first = now;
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
                    if key.is_some() {
                        let version = m
                            .fifo
                            .as_ref()
                            .ok_or(Error::ServiceUnavailable)?
                            .lease_version;
                        leases.push(Lease {
                            id: m.id,
                            nonce: m.nonce,
                            version,
                            handle: handle.clone(),
                        });
                    }
                    if let Some(data) = preloaded_iter.next() {
                        out.push(m.render(input, &data, handle));
                    } else {
                        claimed.push((m, handle));
                    }
                }
                if let (Some(key), Some(fingerprint)) = (&key, fingerprint) {
                    let attempt = Attempt {
                        generation: d.g,
                        fingerprint,
                        visibility,
                        leases,
                    };
                    d.remember(key.clone(), old, attempt, now)?;
                }
                let claim_gen = d.g;
                d.finish(self).await?;
                coord.note_commit();
                if !max_claimed_orders.is_empty() {
                    let mut floors = coord.floors.lock().unwrap();
                    for (tenant, order) in max_claimed_orders {
                        floors.advance_ready(claim_gen, &tenant, order.saturating_add(1));
                    }
                }
                if claimed.is_empty() {
                    if visibility > 0 && self.now()? >= deadline {
                        return Err(Error::ServiceUnavailable);
                    }
                    Ok(ClaimOutcome::Ready(Some(out)))
                } else {
                    Ok(ClaimOutcome::DeferredPayloads {
                        claimed,
                        deadline,
                        visibility,
                    })
                }
            })
            .await?
        };

        match outcome {
            ClaimOutcome::Ready(res) => Ok(res),
            ClaimOutcome::DeferredPayloads {
                claimed,
                deadline,
                visibility,
            } => {
                let payloads = self.read_claimed_payloads(q, &claimed).await?;
                if visibility > 0 && self.now()? >= deadline {
                    return Err(Error::ServiceUnavailable);
                }
                let out = claimed
                    .into_iter()
                    .zip(payloads)
                    .map(|((m, handle), data)| m.render(input, &data, handle))
                    .collect();
                Ok(Some(out))
            }
        }
    }
}
