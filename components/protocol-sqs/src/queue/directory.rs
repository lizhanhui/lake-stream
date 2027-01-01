mod topology;

use std::sync::{OnceLock, atomic::Ordering};

use partition_client::Mutation;
use serde::{Deserialize, Serialize};
use uuid::Uuid;

use super::{
    Guard, Header, Prefetched, Queue, Spec, Store,
    delivery::{Tenant, by_tenant},
    keys::{self, Group, row},
    payload,
    store::{Version, delete, put, retry},
};
use crate::{Error, Result};

#[derive(Default, Serialize, Deserialize)]
struct Account {
    reserved: u32,
    lifetime: u64,
    epoch: u64,
    pending: Option<Uuid>,
}

#[derive(Clone, Copy, Serialize, Deserialize, PartialEq)]
pub(super) enum Phase {
    Creating,
    Active,
    Deleting,
    Tombstone(u64),
}

#[derive(Serialize, Deserialize)]
pub(super) struct Name {
    pub id: Uuid,
    pub phase: Phase,
    operation: Uuid,
    stream: Option<u64>,
    marker: [u8; 32],
}
#[derive(Serialize, Deserialize)]
struct Intent {
    id: Uuid,
    name: String,
    spec: Option<Spec>,
    created: u64,
    stream: Option<u64>,
}
#[derive(Serialize, Deserialize)]
pub(super) struct Cleanup {
    pub id: Uuid,
    pub stream: u64,
    pub due: u64,
}

impl Name {
    pub fn queue(&self, dir: &Group, name: &str) -> Result<Queue> {
        let stream = self.stream.ok_or(Error::ServiceUnavailable)?;
        Ok(Queue {
            id: self.id,
            stream,
            dir: dir.clone(),
            group: dir.queue(self.id),
            name: name.into(),
            generation: 1,
            marker: self.marker,
        })
    }
}

#[derive(Serialize, Deserialize)]
struct PageToken {
    principal: String,
    prefix: String,
    last: String,
    expires: u64,
}

impl Store {
    /// Resolve `(account, name)` and, on a cached `Name` hit, prefetch `[Q, H, F/""]`
    /// in a single `kv.multi_get` RPC on the queue's own shard (0 Directory shard RPCs
    /// and -2 serial KV round-trips on steady-state Send/Receive/Delete).
    pub(crate) async fn resolve_hot(
        &self,
        account: &str,
        name: &str,
    ) -> Result<(Queue, Prefetched)> {
        if let Some(mut cached) = self.cached_queue(account, name) {
            let g = cached.generation;
            let epoch = self
                .coordinator(cached.id)
                .commit_epoch
                .load(Ordering::Acquire);
            let keys = [
                cached.group.key(b"Q"),
                cached.group.key(row(g, b'H')),
                cached.group.key(by_tenant(g, b'F', "")),
            ];
            let fetched = self.get_raw_many(&keys).await;
            if let Ok(mut records) = fetched
                && records.len() == 3
                && let Some(q_rec) = records[0].take()
                && let Ok(q_ver) = Version::<Guard>::decode(&q_rec)
                && let Ok(guard) = Self::validate_active_guard(&cached, q_ver)
            {
                let same_gen = guard.value.generation == g;
                cached.generation = guard.value.generation;
                if !same_gen {
                    self.cache_queue(account, name, &cached);
                }
                self.verify_stream_cached(&cached).await?;
                let (header, default_tenant) = if same_gen {
                    let h = records[1]
                        .as_ref()
                        .and_then(|r| Version::<Header>::decode(r).ok());
                    let t = match records[2].as_ref() {
                        Some(r) => Version::<Tenant>::decode(r).ok().map(Some),
                        None => Some(None),
                    };
                    (h, t)
                } else {
                    (None, None)
                };
                return Ok((
                    cached,
                    Prefetched {
                        guard,
                        header,
                        default_tenant,
                        epoch,
                    },
                ));
            }
            self.evict_queue_name(account, name);
        }
        let dir = self.directory(account);
        let entry = self
            .get::<Name>(dir.key(format!("N/{name}")))
            .await?
            .ok_or(Error::QueueDoesNotExist)?
            .value;
        match entry.phase {
            Phase::Active => {
                let mut q = entry.queue(&dir, name)?;
                let guard = self.guard(&q).await?;
                q.generation = guard.value.generation;
                self.verify_stream_cached(&q).await?;
                self.cache_queue(account, name, &q);
                Ok((q, Prefetched::guard_only(guard)))
            }
            Phase::Tombstone(_) => Err(Error::QueueDoesNotExist),
            _ => Err(Error::ServiceUnavailable),
        }
    }

    #[cfg(test)]
    pub(crate) async fn resolve(&self, account: &str, name: &str) -> Result<Queue> {
        self.resolve_hot(account, name).await.map(|(q, _)| q)
    }
    pub(crate) async fn create(&self, account: &str, name: &str, spec: Spec) -> Result<Queue> {
        let dir = self.directory(account);
        let key = dir.key(format!("N/{name}"));
        spec.policies
            .validate(&self.arn_prefix(&dir)?, name, |_, _| true)?;
        let pinned = OnceLock::new();
        retry(|| async {
            self.help_topology(&dir).await?;
            let current = self.get::<Name>(key.clone()).await?;
            if let Some(entry) = &current {
                let n = &entry.value;
                if pinned.get().is_some_and(|id| n.id != *id) {
                    return Err(Error::ServiceUnavailable);
                }
                match n.phase {
                    Phase::Active => {
                        let mut q = n.queue(&dir, name)?;
                        let guard = self.current(&q).await?;
                        q.generation = guard.generation;
                        self.log.verify(&self.stream_name(q.id), q.stream).await?;
                        if guard.spec != spec {
                            return Err(Error::QueueNameExists);
                        }
                        return Ok(q);
                    }
                    Phase::Creating => {
                        pinned.get_or_init(|| n.id);
                        self.advance(&dir, name, entry).await?;
                        return Err(Error::Conflict);
                    }
                    Phase::Deleting => return Err(Error::ServiceUnavailable),
                    Phase::Tombstone(t) if self.now()? < t => {
                        return Err(Error::QueueDeletedRecently);
                    }
                    Phase::Tombstone(_) => (),
                }
            }
            if pinned.get().is_some() {
                return Err(Error::ServiceUnavailable);
            }
            let root = self.get::<Account>(dir.key(b"A")).await?;
            let rev = root.as_ref().map(|a| a.rev);
            let mut a = root.map(|a| a.value).unwrap_or_default();
            if a.pending.is_some() {
                return Err(Error::Conflict);
            }
            if a.reserved >= 10_000 || a.lifetime >= 100_000 {
                return Err(Error::OverLimit);
            }
            a.reserved += 1;
            a.lifetime += 1;
            let id = Uuid::new_v4();
            let operation = Uuid::new_v4();
            let n = Name {
                id,
                operation,
                phase: Phase::Creating,
                stream: None,
                marker: payload::marker_digest(id, operation),
            };
            let intent = Intent {
                id,
                name: name.into(),
                spec: Some(spec.clone()),
                created: self.now()?,
                stream: None,
            };
            let mut ops = Vec::new();
            if spec.policies.route.is_some() {
                let graph = self.creation_edge(&dir, name, id, &spec).await?;
                ops.push(graph.reserve(&dir, &mut a)?);
            }
            ops.extend([
                put(dir.key(b"A"), &a, rev)?,
                put(key.clone(), &n, current.map(|n| n.rev))?,
                put(dir.key(format!("O/{operation}")), &intent, None)?,
            ]);
            self.commit(&ops).await?;
            pinned.get_or_init(|| id);
            Err(Error::Conflict)
        })
        .await
    }

    // Only directory CAS can publish the result of an external provisioning step.
    pub(super) async fn advance(
        &self,
        dir: &Group,
        name: &str,
        entry: &Version<Name>,
    ) -> Result<()> {
        let n = &entry.value;
        let nk = dir.key(format!("N/{name}"));
        let ok = dir.key(format!("O/{}", n.operation));
        let mut intent = self.required::<Intent>(ok.clone()).await?;
        if intent.value.id != n.id || intent.value.name != name || intent.value.stream != n.stream {
            return Err(Error::Conflict);
        }
        let group = dir.queue(n.id);
        let qk = group.key(b"Q");
        let mut updated = Name {
            id: n.id,
            phase: n.phase,
            operation: n.operation,
            stream: n.stream,
            marker: n.marker,
        };
        let mut ops = Vec::<Mutation>::new();
        match n.phase {
            Phase::Creating => {
                if n.marker != payload::marker_digest(n.id, n.operation) {
                    return Err(Error::ServiceUnavailable);
                }
                let stream = self
                    .log
                    .provision(&self.stream_name(n.id), n.id, n.operation, n.stream)
                    .await?;
                if n.stream.is_none() {
                    updated.stream = Some(stream);
                    intent.value.stream = Some(stream);
                    return self
                        .commit(&[
                            put(nk, &updated, Some(entry.rev))?,
                            put(ok, &intent.value, Some(intent.rev))?,
                        ])
                        .await;
                }
                if n.stream != Some(stream) {
                    return Err(Error::ServiceUnavailable);
                }
                if self.get::<Guard>(qk.clone()).await?.is_none() {
                    let spec = intent.value.spec.ok_or(Error::ServiceUnavailable)?;
                    let guard = Guard {
                        id: n.id,
                        stream,
                        marker: n.marker,
                        open: true,
                        epoch: 0,
                        route_epoch: 0,
                        frozen: None,
                        purging: false,
                        target: None,
                        generation: 1,
                        spec,
                        created: intent.value.created,
                        modified: intent.value.created,
                        purged: None,
                        floor: 0,
                    };
                    let mut initial = vec![
                        put(qk, &guard, None)?,
                        put(group.key(b"X"), &(), None)?,
                        put(group.key(keys::row(1, b'H')), &Header::default(), None)?,
                    ];
                    if guard.spec.fifo {
                        initial.push(put(group.key(b"S"), &0u128, None)?);
                    }
                    self.commit(&initial).await?;
                }
                let guard = self.guard(&n.queue(dir, name)?).await?;
                // A routed create is published together with its directory edges.
                if guard.value.spec.policies.route.is_some() {
                    return Ok(());
                }
                updated.phase = Phase::Active;
            }
            Phase::Deleting => {
                let guard = self.required::<Guard>(qk).await?;
                if guard.value.id != n.id
                    || Some(guard.value.stream) != n.stream
                    || guard.value.marker != n.marker
                {
                    return Err(Error::ServiceUnavailable);
                }
                // Only the committed graph decision can close this queue.
                if guard.value.frozen.is_some() || guard.value.open {
                    return Err(Error::Conflict);
                }
                let mut a = self.required::<Account>(dir.key(b"A")).await?;
                a.value.reserved = a
                    .value
                    .reserved
                    .checked_sub(1)
                    .ok_or(Error::ServiceUnavailable)?;
                let cleanup = Cleanup {
                    id: n.id,
                    stream: guard.value.stream,
                    due: self.now()? + 120_500,
                };
                ops.push(put(dir.key(b"A"), &a.value, Some(a.rev))?);
                ops.push(put(dir.key(format!("C/{}", n.id)), &cleanup, None)?);
                updated.phase = Phase::Tombstone(self.now()? + 60_500);
            }
            _ => return Ok(()),
        }
        ops.extend([put(nk, &updated, Some(entry.rev))?, delete(ok, intent.rev)]);
        self.commit(&ops).await
    }

    pub(crate) async fn delete_queue(&self, q: &Queue) -> Result<()> {
        self.invalidate_stream_cache(q.id, q.stream);
        self.evict_coordinator(q.id);
        if let Some(account) = q.dir.partition.key.strip_prefix(self.prefix.as_slice())
            && let Ok(account) = std::str::from_utf8(account)
        {
            self.evict_queue_name(account, &q.name);
        }
        let dir = &q.dir;
        let key = dir.key(format!("N/{}", q.name));
        retry(|| async {
            self.help_topology(dir).await?;
            let entry = self.required::<Name>(key.clone()).await?;
            if entry.value.id != q.id {
                return Err(Error::QueueDoesNotExist);
            }
            match entry.value.phase {
                Phase::Active => {
                    self.remove_node(q).await?;
                    Err(Error::Conflict)
                }
                Phase::Deleting => self.advance(dir, &q.name, &entry).await,
                Phase::Tombstone(_) => Ok(()),
                _ => Err(Error::ServiceUnavailable),
            }
        })
        .await
    }

    pub(crate) async fn list(
        &self,
        account: &str,
        principal: &str,
        prefix: &str,
        max: Option<usize>,
        token: Option<&str>,
        allowed: impl Fn(&str) -> bool,
    ) -> Result<(Vec<String>, Option<String>)> {
        let dir = self.directory(account);
        let scope = &dir.partition.key;
        let mut after = None;
        if let Some(token) = token {
            let page: PageToken = self
                .tokens
                .pagination
                .verify(scope, token)
                .ok_or(Error::InvalidNextToken)?;
            if page.expires <= self.now()?
                || page.principal != principal
                || page.prefix != prefix
                || max.is_none()
            {
                return Err(Error::InvalidNextToken);
            }
            after = Some(format!("N/{}", page.last).into_bytes());
        }
        let mut names = Vec::<String>::new();
        let start = format!("N/{prefix}");
        for _ in 0..4096 {
            let page = self
                .rows(&dir, start.as_bytes(), after.as_deref(), 64)
                .await?;
            if page.is_empty() {
                return Ok((names, None));
            }
            for (k, v) in page {
                let n = Version::<Name>::decode(&v)?.value;
                let name =
                    std::str::from_utf8(&k.row[2..]).map_err(|_| Error::ServiceUnavailable)?;
                after = Some(k.row.to_vec());
                if n.phase != Phase::Active || !allowed(name) {
                    continue;
                }
                self.guard(&n.queue(&dir, name)?).await?;
                if names.len() == max.unwrap_or(1000) {
                    let page = PageToken {
                        principal: principal.into(),
                        prefix: prefix.into(),
                        last: names.last().unwrap().clone(),
                        expires: self.now()? + 900_000,
                    };
                    return Ok((names, Some(self.tokens.pagination.issue(scope, &page)?)));
                }
                names.push(name.into());
                if max.is_none() && names.len() == 1000 {
                    return Ok((names, None));
                }
            }
        }
        Err(Error::ServiceUnavailable)
    }
}
