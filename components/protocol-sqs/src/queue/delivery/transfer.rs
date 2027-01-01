//! Outbox, reservation and applied result live in different queue groups.
//! Nothing here requires a transaction across groups, or a surviving PS receipt.
use std::sync::atomic::Ordering;

use partition_client::{Condition, Mutation};
use serde::{Deserialize, Serialize};
use uuid::Uuid;

use super::{
    Decision, Fifo, Guard, Message, Queue, State, Store, Version, check, delete, index, message,
    put,
};
use crate::queue::keys::Group;
use crate::{Error, Result};

#[derive(Serialize, Deserialize)]
struct Endpoint {
    id: Uuid,
    name: String,
    generation: u64,
    stream: u64,
    marker: [u8; 32],
}
impl Endpoint {
    fn from_queue(q: &Queue) -> Self {
        Self {
            id: q.id,
            name: q.name.clone(),
            generation: q.generation,
            stream: q.stream,
            marker: q.marker,
        }
    }
    fn queue(&self, dir: &Group) -> Queue {
        Queue {
            id: self.id,
            name: self.name.clone(),
            generation: self.generation,
            stream: self.stream,
            marker: self.marker,
            dir: dir.clone(),
            group: dir.queue(self.id),
        }
    }
}
#[derive(Serialize, Deserialize)]
struct Transfer {
    id: Uuid,
    source: Endpoint,
    target: Endpoint,
    epoch: u64,
    item: Uuid,
    offset: u64,
}
#[derive(Serialize, Deserialize, PartialEq, Clone, Copy)]
enum Outcome {
    Published,
    Expired,
    Fenced,
    Capacity,
}
#[derive(Serialize, Deserialize)]
struct Applied {
    source: Uuid,
    id: Uuid,
    outcome: Outcome,
}
impl Transfer {
    fn applied(&self, outcome: Outcome) -> Applied {
        Applied {
            source: self.source.id,
            id: self.id,
            outcome,
        }
    }
}
impl Store {
    pub(super) async fn start_transfer(
        &self,
        mut d: Decision<'_>,
        guard: &Guard,
        mut m: Message,
        rev: u64,
    ) -> Result<()> {
        let source = d.q;
        let id = guard.target.ok_or(Error::ServiceUnavailable)?;
        let route = guard
            .spec
            .policies
            .route
            .as_ref()
            .ok_or(Error::ServiceUnavailable)?;
        let name = route
            .dead_letter_target_arn
            .rsplit(':')
            .next()
            .ok_or(Error::ServiceUnavailable)?;
        let target = self
            .required::<Guard>(source.dir.queue(id).key(b"Q"))
            .await?
            .value;
        if !target.open
            || target.frozen.is_some()
            || target.purging
            || target.id != id
            || target.spec.fifo != source.fifo()
        {
            return Err(Error::ServiceUnavailable);
        }
        let transfer = Transfer {
            id: Uuid::new_v4(),
            source: Endpoint::from_queue(source),
            target: Endpoint {
                id,
                name: name.into(),
                generation: target.generation,
                stream: target.stream,
                marker: target.marker,
            },
            epoch: guard.route_epoch,
            item: m.id,
            offset: m.pointer.offset,
        };
        d.remove(&m, rev)?;
        m.state = State::Moving(transfer.id);
        d.insert(&m, Some(rev))?;
        d.ops.push(put(
            source.group.key(format!("xo/{}", transfer.id)),
            &transfer,
            None,
        )?);
        d.finish(self).await?;
        self.complete(&source.dir, &transfer).await
    }
    pub(super) async fn resume_outbox(&self, q: &Queue, id: Uuid) -> Result<()> {
        let ticket = self
            .required::<Transfer>(q.group.key(format!("xo/{id}")))
            .await?;
        self.complete(&q.dir, &ticket.value).await
    }
    async fn complete(&self, dir: &Group, t: &Transfer) -> Result<()> {
        let src = t.source.queue(dir);
        let dst = t.target.queue(dir);
        let out = src.group.key(format!("xo/{}", t.id));
        // Read the evidence fence BEFORE checking the outbox. GC changes X
        // when it drops applied rows, invalidating even a paused reservation.
        let fence = self.required::<()>(dst.group.key(b"X")).await?;
        let Some(ticket) = self.get::<Transfer>(out.clone()).await? else {
            return Ok(());
        };
        let source = self.control(&src).await?;
        if source.value.generation != src.generation
            || source.value.route_epoch != t.epoch
            || source.value.target != Some(dst.id)
        {
            return Err(Error::Conflict);
        }
        let mut record = self
            .required::<Message>(message(&src, src.generation, t.item))
            .await?;
        let m = &mut record.value;
        if m.state != State::Moving(t.id)
            || m.id != t.item
            || m.pointer.offset != t.offset
            || ticket.rev != record.rev
        {
            return Err(Error::Conflict);
        }
        let outcome = self.settle_destination(t, &src, &dst, m, fence.rev).await?;
        let mut d = self.decision(&src, &source).await?;
        d.ops.push(delete(out, ticket.rev));
        let now = self.now()?;
        if matches!(outcome, Outcome::Fenced | Outcome::Capacity)
            && m.sent > source.value.cutoff(now)
        {
            d.remove(m, record.rev)?;
            // Self-notifications must not spin a parked receive against a
            // full or undersized target. Persist retry time across replicas.
            m.state = if outcome == Outcome::Capacity {
                State::Delayed(now + 5_000)
            } else {
                State::Ready(d.h.value.next())
            };
            d.insert(m, Some(record.rev))?;
        } else {
            self.erase(&mut d, m, record.rev).await?;
        }
        d.finish(self).await?;
        let counter = match outcome {
            Outcome::Published => &self.stats.transfers,
            Outcome::Expired => &self.stats.transfer_expired,
            Outcome::Fenced | Outcome::Capacity => &self.stats.transfer_rejected,
        };
        counter.fetch_add(1, Ordering::Relaxed);
        Ok(())
    }
    async fn settle_destination(
        &self,
        t: &Transfer,
        src: &Queue,
        dst: &Queue,
        m: &Message,
        fence: u64,
    ) -> Result<Outcome> {
        let proof = dst.group.key(format!("xa/{}", t.id));
        let inbound = dst.group.key(format!("xi/{}", t.id));
        if let Some(applied) = self.get::<Applied>(proof.clone()).await? {
            return Ok(applied.value.outcome);
        }
        if self.get::<Transfer>(inbound.clone()).await?.is_none() {
            let guard = self.control(dst).await?;
            let mut ops = vec![
                check(dst.group.key(b"Q"), guard.rev),
                check(dst.group.key(b"X"), fence),
            ];
            if guard.value.generation != dst.generation
                || guard.value.frozen.is_some()
                || guard.value.purging
            {
                ops.push(Mutation::check(inbound, Condition::Absent));
                ops.push(put(proof, &t.applied(Outcome::Fenced), None)?);
                self.commit(&ops).await?;
                return Ok(Outcome::Fenced);
            }
            ops.push(Mutation::check(proof.clone(), Condition::Absent));
            ops.push(put(inbound.clone(), t, None)?);
            self.commit(&ops).await?;
        }
        let reservation = self.required::<Transfer>(inbound.clone()).await?;
        let guard = self.control(dst).await?;
        if guard.value.generation != dst.generation || reservation.value.id != t.id {
            return Err(Error::Conflict);
        }
        let mut d = self.decision(dst, &guard).await?;
        d.ops.push(delete(inbound, reservation.rev));
        let expired = async || -> Result<bool> {
            let now = self.now()?;
            Ok((!dst.fifo() && m.sent <= guard.value.cutoff(now))
                || m.sent <= self.control(src).await?.value.cutoff(now))
        };
        let outcome = if expired().await? {
            Outcome::Expired
        } else if m.size > guard.value.spec.maximum as u64
            || m.size > self.max_live_bytes.saturating_sub(d.h.value.live_bytes)
        {
            Outcome::Capacity
        } else {
            self.log
                .verify(&self.stream_name(src.id), src.stream)
                .await?;
            self.log
                .verify(&self.stream_name(dst.id), dst.stream)
                .await?;
            let data = self
                .log
                .read(src.stream, src.id, src.generation, m.id, &m.pointer)
                .await
                .inspect_err(|_| {
                    self.stats.payload_errors.fetch_add(1, Ordering::Relaxed);
                    log::error!(
                        "SQS transfer payload unavailable; check physical retention before resuming"
                    );
                })?;
            let pointer = self
                .log
                .append(dst.stream, dst.id, dst.generation, m.id, &data)
                .await?;
            self.stats.appends.fetch_add(1, Ordering::Relaxed);
            let now = self.now()?;
            if expired().await? {
                Outcome::Expired
            } else {
                let mut moved = Message {
                    id: m.id,
                    pointer,
                    sender: m.sender.clone(),
                    tenant: m.tenant.clone(),
                    size: m.size,
                    count: m.count,
                    first: m.first,
                    local_count: 0,
                    start: 0,
                    nonce: Uuid::nil(),
                    source_arn: Some(format!("{}{}", self.arn_prefix(&src.dir)?, src.name)),
                    sent: if dst.fifo() { now } else { m.sent },
                    fifo: None,
                    state: State::Ready(d.h.value.next()),
                };
                if dst.fifo() {
                    let sequence = d.allocate_sequence(self).await?;
                    moved.fifo = Some(Fifo {
                        sequence,
                        dedup: m.id.to_string(),
                        lease_version: 0,
                    });
                } else if guard.value.spec.delay != 0 {
                    moved.state = State::Delayed(now + guard.value.spec.delay * 1000);
                }
                d.h.value.live_bytes += m.size;
                d.insert(&moved, None)?;
                d.ops.push(put(
                    dst.group.key(index(d.g, b'T', moved.sent, m.id)),
                    &m.id,
                    None,
                )?);
                Outcome::Published
            }
        };
        d.ops.push(put(proof, &t.applied(outcome), None)?);
        d.finish(self).await?;
        Ok(outcome)
    }
    // A closed barrier forbids new outboxes and reservations. Existing work
    // can finish under that barrier, even if both endpoints are frozen.
    pub(in crate::queue) async fn settle(&self, q: &Queue, barrier: bool) -> Result<()> {
        for prefix in [b"xo/", b"xi/"] {
            for (_, record) in self.rows(&q.group, prefix, None, 8).await? {
                let t = Version::<Transfer>::decode(&record)?;
                self.complete(&q.dir, &t.value).await?;
            }
            if barrier && !self.rows(&q.group, prefix, None, 1).await?.is_empty() {
                return Err(Error::Conflict);
            }
        }
        Ok(())
    }
    pub(in crate::queue) async fn collect_applied(&self, dir: &Group, id: Uuid) -> Result<()> {
        let group = dir.queue(id);
        let page = self.rows(&group, b"xa/", None, 32).await?;
        if page.is_empty() {
            return Ok(());
        }
        let key = group.key(b"X");
        let fence = self.required::<()>(key.clone()).await?;
        let mut ops = Vec::new();
        for (k, r) in page {
            let a = Version::<Applied>::decode(&r)?.value;
            let out = dir.queue(a.source).key(format!("xo/{}", a.id));
            if self.get::<Transfer>(out).await?.is_none() {
                ops.push(delete(k, r.revision));
            }
        }
        if !ops.is_empty() {
            ops.push(put(key, &(), Some(fence.rev))?);
            self.commit(&ops).await?;
        }
        Ok(())
    }
}
