//! L is the ordered membership and outstanding lease window. Only its first
//! unresolved member can own a head row. A leased head has no head row.
use std::collections::BTreeMap;

use partition_client::Key;
use serde::{Deserialize, Serialize};
use uuid::Uuid;

use super::{
    Decision, Guard, Message, Queue, State, Store, Version, by_tenant, delete, index, put, row,
};
use crate::{Error, Result};

#[derive(Clone, Copy, Serialize, Deserialize)]
pub(super) struct Member {
    id: Uuid,
    // None blocks successors; zero is an immediate redelivery. First deliveries
    // keep the original timestamp so a Q revision changes eligibility atomically.
    ready: Option<(u64, u64)>,
}

impl Member {
    fn head(self, g: u64) -> Option<Vec<u8>> {
        self.ready.map(|(sent, order)| {
            [
                row(g, if sent == 0 { b'B' } else { b'P' }).as_slice(),
                &sent.to_be_bytes(),
                &order.to_be_bytes(),
                self.id.as_bytes(),
            ]
            .concat()
        })
    }
}

pub(super) type Changes = BTreeMap<String, BTreeMap<Uuid, Option<Member>>>;

pub(super) fn membership(g: u64, m: &Message, sequence: u128) -> Vec<u8> {
    [
        by_tenant(g, b'L', &m.tenant).as_slice(),
        &sequence.to_be_bytes(),
    ]
    .concat()
}

impl Decision<'_> {
    pub(super) fn member(&mut self, m: &Message, sequence: u128, rev: Option<u64>) -> Result<()> {
        let ready = match m.state {
            State::Ready(order) => Some((if m.local_count == 0 { m.sent } else { 0 }, order)),
            State::Leased(_) | State::Moving(_) => None,
            State::Delayed(_) if m.local_count > 0 => None,
            State::Delayed(_) => return Err(Error::InternalFailure),
        };
        let member = Member { id: m.id, ready };
        let key = self.q.group.key(membership(self.g, m, sequence));
        self.ops.push(put(key, &member, rev)?);
        self.members
            .entry(m.tenant.clone())
            .or_default()
            .insert(m.id, Some(member));
        Ok(())
    }

    pub(super) fn forget_member(&mut self, m: &Message, sequence: u128, rev: u64) {
        let key = self.q.group.key(membership(self.g, m, sequence));
        self.ops.push(delete(key, rev));
        self.members
            .entry(m.tenant.clone())
            .or_default()
            .insert(m.id, None);
    }

    pub(super) async fn schedule_heads(&mut self, store: &Store) -> Result<()> {
        let group = &self.q.group;
        for (tenant, changes) in &self.members {
            // A decision either appends one tail, updates a window in place,
            // or erases one member. Only erasing the head needs its successor.
            let prefix = by_tenant(self.g, b'L', tenant);
            let rows = store.rows(group, &prefix, None, 2).await?;
            let mut members = rows
                .iter()
                .map(|(_, value)| Version::<Member>::decode(value).map(|v| v.value));
            let first = members.next().transpose()?;
            let before = first.and_then(|m| m.head(self.g));
            let after = match first {
                None if changes.len() == 1 => changes.values().next().copied().flatten(),
                None => return Err(Error::Conflict),
                Some(m) => match changes.get(&m.id) {
                    None => Some(m),
                    Some(None) => members.next().transpose()?,
                    Some(updated) => *updated,
                },
            }
            .and_then(|m| m.head(self.g));
            if before == after {
                continue;
            }
            if let Some(old) = before {
                let key = group.key(old);
                let record = store.required::<String>(key.clone()).await?;
                if &record.value != tenant {
                    return Err(Error::ServiceUnavailable);
                }
                self.ops.push(delete(key, record.rev));
            }
            if let Some(new) = after {
                self.ops.push(put(group.key(new), tenant, None)?);
            }
        }
        Ok(())
    }
}

fn eligible_through(now: u64, delay: u64) -> u64 {
    if delay == 0 {
        u64::MAX
    } else {
        now.saturating_sub(delay * 1000 + 500)
    }
}

impl Store {
    pub(super) async fn fifo_candidates(
        &self,
        q: &Queue,
        guard: &Guard,
        max: usize,
    ) -> Result<Vec<(Key, u64, Uuid)>> {
        let g = guard.generation;
        let cutoff = eligible_through(self.now()?, guard.spec.delay);
        let mut out = Vec::new();
        // Merge two bounded ranges by turn. Redeliveries bypass retroactive
        // delay, but a repeatedly released group must not outrank new groups.
        let mut heads = Vec::new();
        for tag in *b"PB" {
            let prefix = row(g, tag);
            for (key, value) in self.rows(&q.group, &prefix, None, max).await? {
                let fields = key
                    .row
                    .get(prefix.len()..prefix.len() + 16)
                    .ok_or(Error::ServiceUnavailable)?;
                let sent = u64::from_be_bytes(fields[..8].try_into().unwrap());
                if sent > cutoff {
                    break;
                }
                let order = u64::from_be_bytes(fields[8..].try_into().unwrap());
                heads.push((order, key, Version::<String>::decode(&value)?.value));
            }
        }
        heads.sort_unstable_by_key(|(order, _, _)| *order);
        for (_, key, tenant) in heads {
            let prefix = by_tenant(g, b'L', &tenant);
            let window = self.rows(&q.group, &prefix, None, max - out.len()).await?;
            let Some((_, head)) = window.first() else {
                return Err(Error::Conflict);
            };
            if Version::<Member>::decode(head)?.value.head(g).as_deref() != Some(key.row.as_ref()) {
                return Err(Error::Conflict);
            }
            for (k, v) in window {
                let member = Version::<Member>::decode(&v)?.value;
                let Some((sent, _)) = member.ready else {
                    break;
                };
                if sent > cutoff {
                    break;
                }
                out.push((k, v.revision, member.id));
            }
            if out.len() == max {
                break;
            }
        }
        Ok(out)
    }

    pub(in crate::queue) async fn fifo_delayed(
        &self,
        q: &Queue,
        g: u64,
        delay: u64,
    ) -> Result<u64> {
        let cutoff = eligible_through(self.now()?, delay);
        if cutoff == u64::MAX {
            return Ok(0);
        }
        // U contains only never-received members. Bound work for approximate counts.
        let after = index(g, b'U', cutoff, Uuid::max());
        let delayed = self
            .rows(&q.group, &row(g, b'U'), Some(&after), 1024)
            .await?;
        Ok(delayed.len() as u64)
    }
}
