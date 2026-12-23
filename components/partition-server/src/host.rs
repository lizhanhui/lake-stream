use crate::{LocalConfig, OpenMode, PartitionStore};
use partition_api::{
    control::{PartitionMap, Server},
    rpc::*,
    *,
};
use serde::Deserialize;
use slatedb_wal::ClusterClient;
use std::{collections::BTreeMap, sync::Arc, time::Duration};
use tokio::{
    net::{TcpListener, TcpStream},
    sync::Semaphore,
    task::{JoinHandle, JoinSet},
    time::timeout,
};

/// Range identity, bounds, generation and object prefix come from PM, not broker TOML.
#[derive(Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct HostConfig {
    pub server: Server,
    pub listen: String,
    pub partitions: Vec<HostedRange>,
    pub replication_factor: u8,
    pub max_in_flight: usize,
    pub keepalive_ms: u64,
    pub concurrency: usize,
}

#[derive(Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct HostedRange {
    pub id: u64,
    pub mode: OpenMode,
}

pub struct PartitionServer {
    stores: BTreeMap<u64, (Assignment, PartitionStore)>,
    slots: Semaphore,
}

impl PartitionServer {
    /// Open only explicitly selected, preassigned ranges. The caller publishes
    /// readiness and checks the resulting map before accepting requests.
    pub async fn open(
        config: &HostConfig,
        map: &PartitionMap,
        assignments: &[Assignment],
        cluster: &str,
        client: Arc<ClusterClient>,
    ) -> Result<Self> {
        if !(1..=256).contains(&config.concurrency)
            || assignments.is_empty()
            || assignments.len() != config.partitions.len()
            || map.servers.get(&config.server.id) != Some(&config.server)
        {
            return Err(invalid("invalid PS configuration or registration"));
        }
        let mut host = Self {
            stores: BTreeMap::new(),
            slots: Semaphore::new(config.concurrency),
        };
        let mut specs = BTreeMap::new();
        let modes: BTreeMap<_, _> = config.partitions.iter().map(|p| (p.id, p.mode)).collect();
        for a in assignments {
            let id = a.range.id.0;
            let spec = map
                .tables
                .get(&a.range.table.0)
                .and_then(|t| {
                    t.iter()
                        .find(|p| p.range == a.range && p.generation == a.generation)
                })
                .ok_or(Error::StaleRoute)?;
            if a.server_id != config.server.id
                || a.incarnation != config.server.incarnation
                || a.epoch == 0
                || !modes.contains_key(&id)
                || specs.insert(id, (a, spec)).is_some()
            {
                return Err(Error::StaleRoute);
            }
        }
        for (id, (a, spec)) in specs {
            let cfg = LocalConfig {
                mode: modes[&id],
                object_store_url: spec.binding.clone(),
                generation: a.generation.to_string(),
                range: a.range.clone(),
                replication_factor: config.replication_factor,
                max_in_flight: config.max_in_flight,
                keepalive_ms: config.keepalive_ms,
            };
            match PartitionStore::start(&cfg, cluster, client.clone()).await {
                Ok(store) => {
                    host.stores.insert(id, (a.clone(), store));
                }
                Err(e) => {
                    let _ = host.close().await;
                    return Err(e);
                }
            }
        }
        Ok(host)
    }
    pub fn verify(&self, map: &PartitionMap) -> Result<()> {
        if self
            .stores
            .iter()
            .all(|(id, (a, _))| map.routes.get(id) == Some(a))
        {
            Ok(())
        } else {
            Err(Error::StaleRoute)
        }
    }
    pub async fn close(&self) -> Result<()> {
        self.slots.close();
        let mut result = Ok(());
        for (_, store) in self.stores.values() {
            result = result.and(store.close().await);
        }
        result
    }
    pub fn listen(self: &Arc<Self>, listener: TcpListener, auth: Auth) -> JoinHandle<()> {
        let host = self.clone();
        tokio::spawn(async move {
            let mut jobs = JoinSet::new();
            loop {
                tokio::select! {
                    Some(_) = jobs.join_next()=>{},
                    incoming = listener.accept(), if jobs.len()<32 => {
                        let Ok((io,_))=incoming else {tokio::time::sleep(Duration::from_millis(100)).await;continue;};
                        jobs.spawn(timeout(Duration::from_secs(35),host.clone().handle(io,auth.clone())));
                    }
                }
            }
        })
    }
    async fn handle(self: Arc<Self>, mut io: TcpStream, auth: Auth) -> Result<()> {
        let req: Request = auth.receive(&mut io, true).await?;
        let exchange = req.exchange;
        let result = self.dispatch(req).await;
        auth.send(&mut io, &Reply { exchange, result }, false).await
    }
}

#[async_trait::async_trait]
impl Dispatch for PartitionServer {
    async fn dispatch(&self, req: Request) -> Result<Response> {
        let (owner, store) = self
            .stores
            .get(&req.assignment.range.id.0)
            .ok_or(Error::StaleRoute)?;
        if *owner != req.assignment {
            return Err(Error::StaleRoute);
        }
        let remaining = req.deadline_ms.saturating_sub(now_ms()?);
        if remaining == 0 || remaining > MAX_TIMEOUT_MS {
            return Err(Error::Deadline);
        }
        let _permit = self.slots.try_acquire().map_err(|_| {
            if self.slots.is_closed() {
                Error::Closed
            } else {
                Error::Overloaded
            }
        })?;
        let write = matches!(req.op, Operation::Write { .. });
        let run = async {
            match req.op {
                Operation::Get(key) => store.get(&key).await.map(Response::Record),
                Operation::MultiGet { keys, read_time } => store
                    .multi_get_at(&keys, read_time)
                    .await
                    .map(Response::Records),
                Operation::Write { id, ops } => {
                    store.write_batch(id, &ops).await.map(Response::Revision)
                }
                Operation::Scan {
                    query,
                    limit,
                    cursor,
                    read_time,
                } => {
                    if cursor.as_ref().is_some_and(|c| c.read_time != read_time) {
                        return Err(Error::StaleCursor);
                    }
                    store
                        .scan_at(query, limit, cursor, read_time)
                        .await
                        .map(|page| Response::Page(Box::new(page)))
                }
            }
        };
        timeout(Duration::from_millis(remaining), run)
            .await
            .map_err(|_| {
                if write {
                    Error::UnknownOutcome
                } else {
                    Error::Deadline
                }
            })?
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use uuid::Uuid;
    #[tokio::test]
    async fn stale_requests_deadlines_and_backpressure_fail_before_mutation() {
        let range = RangePartition {
            id: PartitionId(1),
            table: TableId(1),
            lower: None,
            upper: None,
        };
        let store = crate::tests::open_range(range.clone()).await;
        let assignment = Assignment {
            range,
            generation: Uuid::new_v4(),
            incarnation: Uuid::new_v4(),
            epoch: 1,
            server_id: 3,
        };
        let host = PartitionServer {
            stores: BTreeMap::from([(1, (assignment.clone(), store))]),
            slots: Semaphore::new(1),
        };
        let key = Key::new(TableId(1), 1, "a", "b");
        let req = Request {
            exchange: Uuid::new_v4(),
            assignment,
            deadline_ms: now_ms().unwrap() + 5000,
            op: Operation::Write {
                id: Uuid::new_v4(),
                ops: vec![Mutation::put(key.clone(), "v")],
            },
        };
        for n in 0..5 {
            let mut stale = req.clone();
            match n {
                0 => stale.assignment.epoch += 1,
                1 => stale.assignment.incarnation = Uuid::new_v4(),
                2 => stale.assignment.generation = Uuid::new_v4(),
                3 => stale.assignment.server_id += 1,
                _ => stale.assignment.range.id = PartitionId(99),
            }
            assert!(matches!(host.dispatch(stale).await, Err(Error::StaleRoute)));
        }
        let mut expired = req.clone();
        expired.deadline_ms = 0;
        assert!(matches!(host.dispatch(expired).await, Err(Error::Deadline)));
        let permit = host.slots.acquire().await.unwrap();
        assert!(matches!(
            host.dispatch(req.clone()).await,
            Err(Error::Overloaded)
        ));
        drop(permit);
        assert!(host.stores[&1].1.get(&key).await.unwrap().is_none());
        assert!(matches!(
            host.dispatch(req.clone()).await,
            Ok(Response::Revision(1))
        ));
        host.close().await.unwrap();
        assert!(matches!(host.dispatch(req).await, Err(Error::Closed)));
    }
}
