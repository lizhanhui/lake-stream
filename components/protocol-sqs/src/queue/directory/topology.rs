//! A serializes changes to E (forward) and B (reverse). A reservation owns
//! immutable UUIDs, not names. Helpers may resume either side of the decision.
use std::collections::BTreeMap;

use partition_client::Mutation;
use serde::{Deserialize, Serialize};
use uuid::Uuid;

use super::{
    Account, Group, Guard, Intent, Name, Phase, Queue, Spec, Store, Version, delete, put, retry,
};
use crate::queue::{settings::Strings, store::check};
use crate::{Error, Result};

#[derive(Clone, Serialize, Deserialize)]
struct Node {
    id: Uuid,
    name: String,
}
#[derive(Serialize, Deserialize)]
enum Change {
    Create,
    Edit { spec: Spec, expected: u64 },
    Delete,
}
#[derive(Serialize, Deserialize)]
pub(super) struct Graph {
    source: Node,
    old: Option<Node>,
    new: Option<Node>,
    change: Change,
    decision: Option<bool>,
}
impl Graph {
    pub(super) fn reserve(&self, dir: &Group, a: &mut Account) -> Result<Mutation> {
        let id = Uuid::new_v4();
        a.epoch = a.epoch.checked_add(1).ok_or(Error::OverLimit)?;
        a.pending = Some(id);
        put(dir.key(format!("O/{id}")), self, None)
    }
    fn participants(&self) -> BTreeMap<Uuid, &str> {
        self.old
            .iter()
            .chain(&self.new)
            .chain([&self.source])
            .map(|n| (n.id, n.name.as_str()))
            .collect()
    }
}

impl Store {
    pub(in crate::queue) fn arn_prefix(&self, dir: &Group) -> Result<String> {
        let account = str::from_utf8(&dir.partition.key[self.prefix.len()..])
            .map_err(|_| Error::ServiceUnavailable)?;
        Ok(format!("arn:aws:sqs:{}:{account}:", self.region))
    }
    async fn target(&self, dir: &Group, name: &str, spec: &Spec) -> Result<Option<Node>> {
        let Some(r) = &spec.policies.route else {
            return Ok(None);
        };
        let prefix = self.arn_prefix(dir)?;
        let target = r
            .dead_letter_target_arn
            .strip_prefix(&prefix)
            .ok_or(Error::InvalidAttributeValue)?;
        let n = self
            .get::<Name>(dir.key(format!("N/{target}")))
            .await?
            .filter(|n| n.value.phase == Phase::Active)
            .ok_or(Error::InvalidAttributeValue)?;
        let q = n.value.queue(dir, target)?;
        let control = self.current(&q).await?;
        if control
            .spec
            .policies
            .allow
            .is_some_and(|a| !a.permits(&format!("{prefix}{name}")))
        {
            return Err(Error::InvalidAttributeValue);
        }
        Ok(Some(Node {
            id: q.id,
            name: target.into(),
        }))
    }
    pub(super) async fn creation_edge(
        &self,
        dir: &Group,
        name: &str,
        id: Uuid,
        spec: &Spec,
    ) -> Result<Graph> {
        Ok(Graph {
            source: Node {
                id,
                name: name.into(),
            },
            old: None,
            new: self.target(dir, name, spec).await?,
            change: Change::Create,
            decision: None,
        })
    }
    async fn edge(&self, dir: &Group, id: Uuid) -> Result<Option<Node>> {
        Ok(self
            .get::<Node>(dir.key(format!("E/{id}")))
            .await?
            .map(|v| v.value))
    }
    async fn acyclic(&self, dir: &Group, source: Uuid, target: Option<&Node>) -> Result<()> {
        let mut next = target.map(|n| n.id);
        for _ in 0..10_000 {
            let Some(id) = next else { return Ok(()) };
            if id == source {
                return Err(Error::InvalidAttributeValue);
            }
            next = self.edge(dir, id).await?.map(|n| n.id);
        }
        Err(Error::InvalidAttributeValue)
    }
    async fn stable(&self, dir: &Group) -> Result<Version<Account>> {
        self.help_topology(dir).await?;
        let a = self.required::<Account>(dir.key(b"A")).await?;
        if a.value.pending.is_some() {
            return Err(Error::Conflict);
        }
        Ok(a)
    }
    pub(in crate::queue) async fn edit_policies(&self, q: &Queue, attrs: &Strings) -> Result<()> {
        retry(|| async {
            let a = self.stable(&q.dir).await?;
            let guard = self.guard(q).await?;
            let mut spec = guard.value.spec;
            spec.apply(attrs)?;
            let prefix = self.arn_prefix(&q.dir)?;
            spec.policies.validate(&prefix, &q.name, |_, _| true)?;
            if let Some(allow) = &spec.policies.allow {
                // A restrictive policy can admit at most ten sources.
                for (_, record) in self
                    .rows(&q.dir, format!("B/{}/", q.id).as_bytes(), None, 11)
                    .await?
                {
                    let source = Version::<Node>::decode(&record)?.value;
                    if !allow.permits(&format!("{prefix}{}", source.name)) {
                        return Err(Error::InvalidAttributeValue);
                    }
                }
            }
            let new = self.target(&q.dir, &q.name, &spec).await?;
            // begin checks the account revision read before this walk. No
            // edge can change until the decision; never repeat a potentially
            // long walk under a barrier. A fresh UUID has no incoming edges.
            self.acyclic(&q.dir, q.id, new.as_ref()).await?;
            let change = Change::Edit {
                spec,
                expected: guard.rev,
            };
            self.begin(q, a, new, change).await
        })
        .await
    }
    pub(super) async fn remove_node(&self, q: &Queue) -> Result<()> {
        let a = self.stable(&q.dir).await?;
        if !self
            .rows(&q.dir, format!("B/{}/", q.id).as_bytes(), None, 1)
            .await?
            .is_empty()
        {
            return Err(Error::InvalidAttributeValue);
        }
        self.begin(q, a, None, Change::Delete).await
    }
    async fn begin(
        &self,
        q: &Queue,
        mut a: Version<Account>,
        new: Option<Node>,
        change: Change,
    ) -> Result<()> {
        let dir = &q.dir;
        let nk = dir.key(format!("N/{}", q.name));
        let n = self.required::<Name>(nk.clone()).await?;
        if n.value.id != q.id || n.value.phase != Phase::Active {
            return Err(Error::Conflict);
        }
        let graph = Graph {
            source: Node {
                id: q.id,
                name: q.name.clone(),
            },
            old: self.edge(dir, q.id).await?,
            new,
            change,
            decision: None,
        };
        let ops = [
            graph.reserve(dir, &mut a.value)?,
            put(dir.key(b"A"), &a.value, Some(a.rev))?,
            check(nk, n.rev),
        ];
        self.commit(&ops).await?;
        self.converge(dir, a.value.pending.unwrap(), a.value.epoch)
            .await
    }
    pub(in crate::queue) async fn help_topology(&self, dir: &Group) -> Result<()> {
        if let Some(a) = self.get::<Account>(dir.key(b"A")).await?
            && let Some(id) = a.value.pending
        {
            self.converge(dir, id, a.value.epoch).await?;
        }
        Ok(())
    }
    async fn prepare_create(&self, dir: &Group, source: &Node) -> Result<()> {
        let key = dir.key(format!("N/{}", source.name));
        for _ in 0..2 {
            let n = self.required::<Name>(key.clone()).await?;
            if n.value.id != source.id || n.value.phase != Phase::Creating {
                return Err(Error::Conflict);
            }
            if n.value.stream.is_some()
                && self
                    .get::<Guard>(dir.queue(source.id).key(b"Q"))
                    .await?
                    .is_some()
            {
                break;
            }
            self.advance(dir, &source.name, &n).await?;
        }
        Ok(())
    }
    async fn converge(&self, dir: &Group, op: Uuid, epoch: u64) -> Result<()> {
        let key = dir.key(format!("O/{op}"));
        let mut intent = self.required::<Graph>(key.clone()).await?;
        let graph = &mut intent.value;
        if graph.decision.is_none() {
            if matches!(graph.change, Change::Create) {
                self.prepare_create(dir, &graph.source).await?;
            }
            let mut commit = true;
            for (id, name) in graph.participants() {
                let n = self.required::<Name>(dir.key(format!("N/{name}"))).await?;
                if n.value.id != id {
                    return Err(Error::Conflict);
                }
                let q = n.value.queue(dir, name)?;
                let mut v = self.control(&q).await?;
                if v.value.purging {
                    self.finish_purge(&q).await?;
                    return Err(Error::Conflict);
                }
                if v.value.epoch >= epoch {
                    return Err(Error::Conflict);
                }
                if v.value.frozen == Some(epoch) {
                    continue;
                }
                if v.value.frozen.is_some() {
                    return Err(Error::Conflict);
                }
                if id == graph.source.id
                    && let Change::Edit { expected, .. } = graph.change
                    && expected != v.rev
                {
                    commit = false;
                    break;
                }
                v.value.frozen = Some(epoch);
                self.commit(&[put(q.group.key(b"Q"), &v.value, Some(v.rev))?])
                    .await?;
            }
            let mut ops = Vec::new();
            if commit {
                for (id, name) in graph.participants() {
                    let n = self.required::<Name>(dir.key(format!("N/{name}"))).await?;
                    let q = n.value.queue(dir, name)?;
                    if id != q.id || self.control(&q).await?.value.frozen != Some(epoch) {
                        return Err(Error::Conflict);
                    }
                    self.settle(&q, true).await?;
                }
                self.graph_ops(dir, graph, &mut ops).await?;
            }
            let a = self.required::<Account>(dir.key(b"A")).await?;
            if a.value.pending != Some(op) {
                return Err(Error::Conflict);
            }
            graph.decision = Some(commit);
            ops.push(check(dir.key(b"A"), a.rev));
            ops.push(put(key.clone(), graph, Some(intent.rev))?);
            self.commit(&ops).await?;
            intent = self.required::<Graph>(key.clone()).await?;
        }
        let graph = &intent.value;
        let committed = graph.decision.ok_or(Error::Conflict)?;
        for (id, _) in graph.participants() {
            let qk = dir.queue(id).key(b"Q");
            let mut v = self.required::<Guard>(qk.clone()).await?;
            let g = &mut v.value;
            if g.epoch >= epoch {
                continue;
            }
            if committed {
                if g.frozen != Some(epoch) {
                    return Err(Error::Conflict);
                }
                if id == graph.source.id {
                    g.target = graph.new.as_ref().map(|n| n.id);
                    g.route_epoch = epoch;
                    match &graph.change {
                        Change::Create => (),
                        Change::Delete => g.open = false,
                        Change::Edit { spec, .. } => {
                            let now = self.now()?;
                            g.floor = g.cutoff(now);
                            g.spec = spec.clone();
                            g.floor = g.cutoff(now);
                            g.modified = now;
                        }
                    }
                }
            }
            g.frozen = None;
            g.epoch = epoch;
            self.commit(&[put(qk, g, Some(v.rev))?]).await?;
            self.notify(id);
        }
        let mut a = self.required::<Account>(dir.key(b"A")).await?;
        if a.value.pending != Some(op) {
            return Err(Error::Conflict);
        }
        a.value.pending = None;
        self.commit(&[
            put(dir.key(b"A"), &a.value, Some(a.rev))?,
            delete(key, intent.rev),
        ])
        .await?;
        if committed {
            Ok(())
        } else {
            Err(Error::Conflict)
        }
    }
    async fn graph_ops(&self, dir: &Group, graph: &Graph, ops: &mut Vec<Mutation>) -> Result<()> {
        let source = &graph.source;
        let name = &source.name;
        let nk = dir.key(format!("N/{name}"));
        let mut n = self.required::<Name>(nk.clone()).await?;
        if n.value.id != source.id {
            return Err(Error::Conflict);
        }
        match graph.change {
            Change::Create => {
                let key = dir.key(format!("O/{}", n.value.operation));
                let provisioning = self.required::<Intent>(key.clone()).await?;
                n.value.phase = Phase::Active;
                ops.extend([
                    delete(key, provisioning.rev),
                    put(nk, &n.value, Some(n.rev))?,
                ]);
            }
            Change::Delete => {
                let op = Uuid::new_v4();
                n.value.operation = op;
                n.value.phase = Phase::Deleting;
                let deletion = Intent {
                    id: source.id,
                    name: name.clone(),
                    created: self.now()?,
                    spec: None,
                    stream: n.value.stream,
                };
                ops.extend([
                    put(dir.key(format!("O/{op}")), &deletion, None)?,
                    put(nk, &n.value, Some(n.rev))?,
                ]);
            }
            Change::Edit { .. } => ops.push(check(nk, n.rev)),
        }
        if graph.old.as_ref().map(|n| n.id) == graph.new.as_ref().map(|n| n.id) {
            return Ok(());
        }
        let edge = dir.key(format!("E/{}", source.id));
        let old = self.get::<Node>(edge.clone()).await?;
        if old.as_ref().map(|v| v.value.id) != graph.old.as_ref().map(|n| n.id) {
            return Err(Error::Conflict);
        }
        if let Some(previous) = &old {
            let back = dir.key(format!("B/{}/{name}", previous.value.id));
            let v = self.required::<Node>(back.clone()).await?;
            ops.push(delete(back, v.rev));
        }
        if let Some(next) = &graph.new {
            ops.push(put(edge, next, old.map(|v| v.rev))?);
            ops.push(put(dir.key(format!("B/{}/{name}", next.id)), source, None)?);
        } else if let Some(old) = old {
            ops.push(delete(edge, old.rev));
        }
        Ok(())
    }
}
#[derive(Serialize, Deserialize)]
struct SourcePage {
    principal: String,
    target: Uuid,
    epoch: u64,
    last: String,
    expires: u64,
}
impl Store {
    pub(crate) async fn sources(
        &self,
        q: &Queue,
        principal: &str,
        max: Option<usize>,
        token: Option<&str>,
        allowed: impl Fn(&str) -> bool,
    ) -> Result<(Vec<String>, Option<String>)> {
        let a = self.stable(&q.dir).await?;
        self.guard(q).await?;
        let epoch = a.value.epoch;
        let mut scope = q.dir.partition.key.to_vec();
        scope.extend_from_slice(b"/ListDeadLetterSourceQueues");
        let prefix = format!("B/{}/", q.id);
        let mut after = None;
        if let Some(token) = token {
            let page: SourcePage = self
                .tokens
                .pagination
                .verify(&scope, token)
                .ok_or(Error::InvalidNextToken)?;
            if page.principal != principal
                || page.target != q.id
                || page.epoch != epoch
                || page.expires <= self.now()?
                || max.is_none()
            {
                return Err(Error::InvalidNextToken);
            }
            after = Some(format!("{prefix}{}", page.last).into_bytes());
        }
        let mut names = Vec::<String>::new();
        let mut next = None;
        'pages: loop {
            let rows = self
                .rows(&q.dir, prefix.as_bytes(), after.as_deref(), 64)
                .await?;
            if rows.is_empty() {
                break;
            }
            for (key, value) in rows {
                after = Some(key.row.to_vec());
                let node = Version::<Node>::decode(&value)?.value;
                if !allowed(&node.name) {
                    continue;
                }
                if names.len() == max.unwrap_or(1000) {
                    if max.is_some() {
                        let page = SourcePage {
                            principal: principal.into(),
                            target: q.id,
                            epoch,
                            last: names.last().unwrap().clone(),
                            expires: self.now()? + 900_000,
                        };
                        next = Some(self.tokens.pagination.issue(&scope, &page)?);
                    }
                    break 'pages;
                }
                names.push(node.name);
            }
        }
        let end = self.required::<Account>(q.dir.key(b"A")).await?;
        if end.value.epoch != epoch || end.value.pending.is_some() {
            return Err(Error::ServiceUnavailable);
        }
        Ok((names, next))
    }
}
