//! One attempt on a pinned map, then at most one retry on stale routing or transport loss.
use crate::{
    control::{PartitionMap, Server},
    rpc::*,
    *,
};
use std::{collections::BTreeMap, sync::Arc, time::Duration};
use tokio::{
    net::TcpStream,
    sync::{Mutex, RwLock},
    time::timeout,
};
use uuid::Uuid;

pub struct Router {
    managers: Managers,
    map: RwLock<Arc<PartitionMap>>,
    refresh: Mutex<()>,
    local: Option<(Server, Arc<dyn Dispatch>)>,
    auth: Auth,
    timeout_ms: u64,
}

impl PartitionClient {
    pub fn routed(
        managers: Managers,
        map: PartitionMap,
        local: Option<(Server, Arc<dyn Dispatch>)>,
        auth: Auth,
        timeout_ms: u64,
    ) -> Result<Self> {
        if !(1..=MAX_TIMEOUT_MS).contains(&timeout_ms) {
            return Err(invalid("invalid partition request timeout"));
        }
        Ok(Self::local(Arc::new(Router {
            managers,
            map: RwLock::new(Arc::new(map)),
            refresh: Mutex::new(()),
            local,
            auth,
            timeout_ms,
        })))
    }
}

impl Router {
    async fn refresh(&self, old: &Arc<PartitionMap>) -> Result<Arc<PartitionMap>> {
        let _lock = self.refresh.lock().await;
        let current = self.map.read().await.clone();
        if !Arc::ptr_eq(&current, old) {
            return Ok(current);
        }
        let fresh = self.managers.directory().await?.map;
        if fresh.revision < current.revision {
            return StaleRouteSnafu.fail();
        }
        let fresh = Arc::new(fresh);
        *self.map.write().await = fresh.clone();
        Ok(fresh)
    }

    async fn send(
        &self,
        map: &PartitionMap,
        a: &Assignment,
        op: Operation,
        deadline_ms: u64,
    ) -> Result<Response> {
        let server = map
            .servers
            .get(&a.server_id)
            .filter(|s| s.incarnation == a.incarnation)
            .ok_or_else(|| StaleRouteSnafu.build())?;
        let exchange = Uuid::new_v4();
        let req = Request {
            exchange,
            assignment: a.clone(),
            deadline_ms,
            op,
        };
        if let Some((identity, dispatcher)) = &self.local
            && identity.id == a.server_id
        {
            if identity != server {
                return StaleRouteSnafu.fail();
            }
            return dispatcher.dispatch(req).await;
        }
        let mut io = TcpStream::connect(&server.endpoint)
            .await
            .map_err(|_| UnavailableSnafu.build())?;
        let write = matches!(req.op, Operation::Write { .. });
        let uncertain = |e| {
            if write {
                UnknownOutcomeSnafu.build()
            } else {
                e
            }
        };
        self.auth
            .send(&mut io, &req, true)
            .await
            .map_err(|e| match e {
                Error::Invalid { .. } => e,
                _ => uncertain(e),
            })?;
        let reply: Reply = self.auth.receive(&mut io, false).await.map_err(uncertain)?;
        if reply.exchange != exchange {
            return Err(uncertain(UnavailableSnafu.build()));
        }
        reply.result
    }

    async fn attempt(&self, map: &PartitionMap, op: &Operation, deadline: u64) -> Result<Response> {
        let route = |k: &Key| {
            map.lookup(k.table, &k.partition)
                .ok_or_else(|| StaleRouteSnafu.build())
        };
        match op {
            Operation::Get(key) => self.send(map, route(key)?, op.clone(), deadline).await,
            Operation::Write { ops, .. } => {
                self.send(map, route(&ops[0].key)?, op.clone(), deadline)
                    .await
            }
            Operation::MultiGet { keys, read_time } => {
                let mut groups = BTreeMap::new();
                for (i, key) in keys.iter().enumerate() {
                    let owner = route(key)?;
                    groups
                        .entry(owner.range.id.0)
                        .or_insert_with(|| (owner, Vec::new()))
                        .1
                        .push(i);
                }
                let mut rows = vec![None; keys.len()];
                let mut size = 0;
                for (a, positions) in groups.values() {
                    let request = Operation::MultiGet {
                        keys: positions.iter().map(|&i| keys[i].clone()).collect(),
                        read_time: *read_time,
                    };
                    let Response::Records(values) = self.send(map, a, request, deadline).await?
                    else {
                        return UnavailableSnafu.fail();
                    };
                    if values.len() != positions.len() {
                        return UnavailableSnafu.fail();
                    }
                    for (&i, value) in positions.iter().zip(values) {
                        size += value.as_ref().map_or(0, |r| r.value.len());
                        if size > 4 * 1024 * 1024 {
                            return Err(invalid("multi-get response exceeds 4 MiB"));
                        }
                        rows[i] = value;
                    }
                }
                Ok(Response::Records(rows))
            }
            Operation::Scan { .. } => unreachable!("scans use routed cursors"),
        }
    }

    // One page visits one owner. A boundary cursor points to the next range
    // without fabricating a store-local continuation for that range.
    async fn scan_page(
        &self,
        map: &PartitionMap,
        op: &Operation,
        after: Option<&Assignment>,
        deadline: u64,
    ) -> Result<Response> {
        let Operation::Scan {
            query, read_time, ..
        } = op
        else {
            return Err(invalid("expected scan"));
        };
        let ranges = map
            .tables
            .get(&query.table.0)
            .ok_or_else(|| StaleRouteSnafu.build())?;
        let mut owners = Vec::new();
        for spec in ranges {
            match ordered::bounds(query, &spec.range) {
                Ok(_) => owners.push(
                    map.routes
                        .get(&spec.range.id.0)
                        .ok_or_else(|| StaleRouteSnafu.build())?,
                ),
                Err(Error::WrongPartition { .. }) => continue,
                Err(e) => return Err(e),
            }
        }
        let index = match after {
            Some(a) => owners
                .iter()
                .position(|owner| *owner == a)
                .ok_or_else(|| StaleCursorSnafu.build())?,
            None => 0,
        };
        let Some(&owner) = owners.get(index) else {
            return UnavailableSnafu.fail();
        };
        let Response::Page(mut page) = self.send(map, owner, op.clone(), deadline).await? else {
            return UnavailableSnafu.fail();
        };
        let continuation = |a: &Assignment, local| Cursor::Routed {
            assignment: a.clone(),
            query: query.clone(),
            read_time: *read_time,
            local,
        };
        page.next = match page.next {
            Some(Cursor::Local(c)) => Some(continuation(owner, Some(Box::new(c)))),
            None => owners.get(index + 1).map(|a| continuation(a, None)),
            _ => return StaleCursorSnafu.fail(),
        };
        Ok(Response::Page(page))
    }

    async fn run(&self, op: Operation, after: Option<&Assignment>) -> Result<Response> {
        let write = matches!(op, Operation::Write { .. });
        let deadline = now_ms()? + self.timeout_ms;
        let run = async {
            let mut map = self.map.read().await.clone();
            let mut uncertain = false;
            for attempt in 0..2 {
                let res = if matches!(op, Operation::Scan { .. }) {
                    self.scan_page(&map, &op, after, deadline).await
                } else {
                    self.attempt(&map, &op, deadline).await
                };
                match res {
                    Err(Error::UnknownOutcome { .. }) if attempt == 0 => {
                        uncertain = true;
                    }
                    Err(
                        Error::StaleRoute { .. }
                        | Error::Unavailable { .. }
                        | Error::Closed { .. }
                        | Error::WrongPartition { .. },
                    ) if attempt == 0 => {
                        map = self.refresh(&map).await?;
                    }
                    Err(_) if uncertain => return UnknownOutcomeSnafu.fail(),
                    Err(Error::StaleRoute { .. }) => return UnavailableSnafu.fail(),
                    other => return other,
                }
            }
            UnavailableSnafu.fail()
        };
        timeout(Duration::from_millis(self.timeout_ms), run)
            .await
            .map_err(|_| {
                if write {
                    UnknownOutcomeSnafu.build()
                } else {
                    DeadlineSnafu.build()
                }
            })?
    }
}

#[async_trait::async_trait]
impl Partition for Router {
    async fn get(&self, key: &Key) -> Result<Option<Record>> {
        match self.run(Operation::Get(key.clone()), None).await? {
            Response::Record(v) => Ok(v),
            _ => UnavailableSnafu.fail(),
        }
    }
    async fn multi_get(&self, keys: &[Key]) -> Result<Vec<Option<Record>>> {
        if keys.len() > 1024 {
            return Err(invalid("too many keys"));
        }
        match self
            .run(
                Operation::MultiGet {
                    keys: keys.to_vec(),
                    read_time: now_ms()?,
                },
                None,
            )
            .await?
        {
            Response::Records(v) => Ok(v),
            _ => UnavailableSnafu.fail(),
        }
    }
    async fn write_batch(&self, id: Uuid, ops: &[Mutation]) -> Result<u64> {
        if id.is_nil() || ops.is_empty() || ops.len() > 1024 {
            return Err(invalid("invalid write request"));
        }
        if ops.iter().any(|op| !op.key.same_group(&ops[0].key)) {
            return MixedGroupsSnafu.fail();
        }
        match self
            .run(
                Operation::Write {
                    id,
                    ops: ops.to_vec(),
                },
                None,
            )
            .await?
        {
            Response::Revision(r) => Ok(r),
            _ => UnknownOutcomeSnafu.fail(),
        }
    }
    async fn scan(&self, query: Query, limit: PageLimit, cursor: Option<Cursor>) -> Result<Page> {
        let (after, read_time, cursor) = match cursor {
            None => (None, now_ms()?, None),
            Some(Cursor::Routed {
                assignment,
                query: q,
                read_time,
                local,
            }) if q == query => (Some(assignment), read_time, local.map(|c| *c)),
            _ => return StaleCursorSnafu.fail(),
        };
        match self
            .run(
                Operation::Scan {
                    query,
                    limit,
                    cursor,
                    read_time,
                },
                after.as_ref(),
            )
            .await?
        {
            Response::Page(page) => Ok(*page),
            _ => UnavailableSnafu.fail(),
        }
    }
}
