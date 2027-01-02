//! One attempt on a pinned map, then at most one retry on stale routing or transport loss.
use crate::{
    control::{PartitionMap, Server},
    rpc::*,
    *,
};
use std::{
    collections::{BTreeMap, HashMap},
    sync::{
        Arc, Mutex as StdMutex,
        atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering},
    },
    time::Duration,
};
use tokio::{
    io::{AsyncWriteExt, BufReader},
    net::TcpStream,
    sync::{Mutex, RwLock, mpsc, oneshot},
    time::timeout,
};
use uuid::Uuid;

const POOL_LANES: usize = 8;
const MUX_WRITE_QUEUE_CAP: usize = 512;
const MAX_OVERLOADED_RETRIES: u32 = 12;
const OVERLOADED_BACKOFF_BASE_MS: u64 = 5;
const OVERLOADED_BACKOFF_CAP_MS: u64 = 100;

/// Cached PartitionServer range-owner descriptor resolved without network I/O.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RouteOwner {
    pub server_id: u64,
    pub endpoint: String,
    pub is_local: bool,
}

/// Lock-free partition client routing telemetry snapshot (no raw topic labels).
#[derive(Debug, Clone, Copy, Default)]
pub struct RouterMetricsSnapshot {
    pub local_requests_total: u64,
    pub remote_requests_total: u64,
    pub pm_map_refreshes_total: u64,
    pub retries_total: u64,
    pub stale_route_retries_total: u64,
    pub overloaded_retries_total: u64,
    pub unknown_outcome_total: u64,
    pub unavailable_total: u64,
    pub scan_pages_total: u64,
    pub scan_range_fanout_total: u64,
}

#[derive(Default)]
pub(crate) struct RouterMetrics {
    local_requests_total: AtomicU64,
    remote_requests_total: AtomicU64,
    pm_map_refreshes_total: AtomicU64,
    retries_total: AtomicU64,
    stale_route_retries_total: AtomicU64,
    overloaded_retries_total: AtomicU64,
    unknown_outcome_total: AtomicU64,
    unavailable_total: AtomicU64,
    scan_pages_total: AtomicU64,
    scan_range_fanout_total: AtomicU64,
}

impl RouterMetrics {
    pub(crate) fn snapshot(&self) -> RouterMetricsSnapshot {
        RouterMetricsSnapshot {
            local_requests_total: self.local_requests_total.load(Ordering::Relaxed),
            remote_requests_total: self.remote_requests_total.load(Ordering::Relaxed),
            pm_map_refreshes_total: self.pm_map_refreshes_total.load(Ordering::Relaxed),
            retries_total: self.retries_total.load(Ordering::Relaxed),
            stale_route_retries_total: self.stale_route_retries_total.load(Ordering::Relaxed),
            overloaded_retries_total: self.overloaded_retries_total.load(Ordering::Relaxed),
            unknown_outcome_total: self.unknown_outcome_total.load(Ordering::Relaxed),
            unavailable_total: self.unavailable_total.load(Ordering::Relaxed),
            scan_pages_total: self.scan_pages_total.load(Ordering::Relaxed),
            scan_range_fanout_total: self.scan_range_fanout_total.load(Ordering::Relaxed),
        }
    }
}

type PendingMap = StdMutex<HashMap<Uuid, oneshot::Sender<Result<Response>>>>;

/// Full-duplex multiplexed TCP connection correlating replies by `exchange: Uuid`.
struct MuxConn {
    tx: mpsc::Sender<bytes::Bytes>,
    pending: Arc<PendingMap>,
    alive: Arc<AtomicBool>,
    in_flight: Arc<AtomicUsize>,
}

struct PendingCleanup {
    pending: Arc<PendingMap>,
    in_flight: Arc<AtomicUsize>,
    exchange: Uuid,
}

impl Drop for PendingCleanup {
    fn drop(&mut self) {
        self.in_flight.fetch_sub(1, Ordering::Relaxed);
        if let Ok(mut guard) = self.pending.lock() {
            guard.remove(&self.exchange);
        }
    }
}

impl MuxConn {
    async fn connect(endpoint: &str, auth: Auth) -> Result<Arc<Self>> {
        let io = TcpStream::connect(endpoint)
            .await
            .map_err(|_| UnavailableSnafu.build())?;
        let _ = io.set_nodelay(true);
        let (reader, mut writer) = io.into_split();
        let mut reader = BufReader::with_capacity(64 * 1024, reader);
        let (tx, mut rx) = mpsc::channel::<bytes::Bytes>(MUX_WRITE_QUEUE_CAP);
        let pending: Arc<PendingMap> = Arc::new(StdMutex::new(HashMap::new()));
        let alive = Arc::new(AtomicBool::new(true));
        let in_flight = Arc::new(AtomicUsize::new(0));

        let w_pending = Arc::clone(&pending);
        let w_alive = Arc::clone(&alive);
        tokio::spawn(async move {
            let mut batch = Vec::with_capacity(64 * 1024);
            while let Some(first) = rx.recv().await {
                // Zero-copy direct write when no second frame is queued; coalesce otherwise.
                let ok = match rx.try_recv() {
                    Err(_) => writer.write_all(&first).await.is_ok(),
                    Ok(second) => {
                        batch.clear();
                        batch.extend_from_slice(&first);
                        batch.extend_from_slice(&second);
                        while batch.len() < 256 * 1024 {
                            match rx.try_recv() {
                                Ok(next) => batch.extend_from_slice(&next),
                                Err(_) => break,
                            }
                        }
                        writer.write_all(&batch).await.is_ok()
                    }
                };
                if !ok {
                    break;
                }
            }
            w_alive.store(false, Ordering::Release);
            if let Ok(mut guard) = w_pending.lock() {
                guard.clear();
            }
        });

        let r_pending = Arc::clone(&pending);
        let r_alive = Arc::clone(&alive);
        tokio::spawn(async move {
            while let Ok(reply) = auth.receive_reply(&mut reader).await {
                let waiter = r_pending
                    .lock()
                    .ok()
                    .and_then(|mut guard| guard.remove(&reply.exchange));
                if let Some(tx) = waiter {
                    let _ = tx.send(reply.result);
                }
            }
            r_alive.store(false, Ordering::Release);
            if let Ok(mut guard) = r_pending.lock() {
                guard.clear();
            }
        });

        Ok(Arc::new(Self {
            tx,
            pending,
            alive,
            in_flight,
        }))
    }

    #[inline]
    fn is_alive(&self) -> bool {
        self.alive.load(Ordering::Acquire) && !self.tx.is_closed()
    }

    #[inline]
    async fn call(&self, exchange: Uuid, frame: bytes::Bytes, write: bool) -> Result<Response> {
        let uncertain = || {
            if write {
                UnknownOutcomeSnafu.build()
            } else {
                UnavailableSnafu.build()
            }
        };
        let (resp_tx, resp_rx) = oneshot::channel();
        {
            if !self.is_alive() {
                return Err(UnavailableSnafu.build());
            }
            let mut guard = self.pending.lock().map_err(|_| UnavailableSnafu.build())?;
            guard.insert(exchange, resp_tx);
        }
        self.in_flight.fetch_add(1, Ordering::Relaxed);
        let _cleanup = PendingCleanup {
            pending: Arc::clone(&self.pending),
            in_flight: Arc::clone(&self.in_flight),
            exchange,
        };
        if self.tx.send(frame).await.is_err() {
            self.alive.store(false, Ordering::Release);
            return Err(uncertain());
        }
        match resp_rx.await {
            Ok(result) => result,
            Err(_) => {
                self.alive.store(false, Ordering::Release);
                Err(uncertain())
            }
        }
    }
}

#[derive(Default)]
struct EndpointPool {
    lanes: [Mutex<Option<Arc<MuxConn>>>; POOL_LANES],
    next: AtomicUsize,
}

pub(crate) struct Router {
    managers: Managers,
    map: RwLock<Arc<PartitionMap>>,
    refresh: Mutex<()>,
    local: Option<(Server, Arc<dyn Dispatch>)>,
    pools: RwLock<HashMap<String, Arc<EndpointPool>>>,
    auth: Auth,
    timeout_ms: u64,
    metrics: Arc<RouterMetrics>,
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
        let metrics = Arc::new(RouterMetrics::default());
        let router = Arc::new(Router {
            managers,
            map: RwLock::new(Arc::new(map)),
            refresh: Mutex::new(()),
            local,
            pools: RwLock::default(),
            auth,
            timeout_ms,
            metrics: Arc::clone(&metrics),
        });
        Ok(Self::with_router(router, metrics))
    }
}

impl Router {
    pub(crate) fn route_owner(
        &self,
        table: TableId,
        partition: &PartitionKey,
    ) -> Option<RouteOwner> {
        let map = self.map.try_read().ok()?;
        let assignment = map.lookup(table, partition)?;
        let server = map
            .servers
            .get(&assignment.server_id)
            .filter(|s| s.incarnation == assignment.incarnation)?;
        let is_local = self
            .local
            .as_ref()
            .is_some_and(|(identity, _)| identity == server);
        Some(RouteOwner {
            server_id: server.id,
            endpoint: server.endpoint.clone(),
            is_local,
        })
    }
    async fn pool_for(&self, endpoint: &str) -> Arc<EndpointPool> {
        if let Some(pool) = self.pools.read().await.get(endpoint) {
            return Arc::clone(pool);
        }
        let mut pools = self.pools.write().await;
        Arc::clone(
            pools
                .entry(endpoint.to_owned())
                .or_insert_with(|| Arc::new(EndpointPool::default())),
        )
    }

    async fn acquire_lane(
        &self,
        pool: &EndpointPool,
        lane_idx: usize,
        endpoint: &str,
        force_reconnect: bool,
    ) -> Result<(Arc<MuxConn>, bool)> {
        let mut slot = pool.lanes[lane_idx].lock().await;
        if !force_reconnect
            && let Some(conn) = slot.as_ref()
            && conn.is_alive()
        {
            return Ok((Arc::clone(conn), true));
        }
        *slot = None;
        let conn = MuxConn::connect(endpoint, self.auth.clone()).await?;
        *slot = Some(Arc::clone(&conn));
        Ok((conn, false))
    }

    async fn exchange_pooled(
        &self,
        endpoint: &str,
        req: &Request,
        write: bool,
    ) -> Result<Response> {
        let frame = self.auth.frame_request(req)?;
        let pool = self.pool_for(endpoint).await;
        // Reuse an already-open lane under moderate load; fan out across lanes when busy.
        let mut chosen = None;
        for (idx, lane) in pool.lanes.iter().enumerate() {
            if let Ok(guard) = lane.try_lock()
                && let Some(conn) = guard.as_ref()
                && conn.is_alive()
                && conn.in_flight.load(Ordering::Relaxed) < 16
            {
                chosen = Some((idx, Arc::clone(conn), true));
                break;
            }
        }
        let (lane_idx, conn, reused) = match chosen {
            Some(c) => c,
            None => {
                let idx = pool.next.fetch_add(1, Ordering::Relaxed) % POOL_LANES;
                let (conn, reused) = self.acquire_lane(&pool, idx, endpoint, false).await?;
                (idx, conn, reused)
            }
        };
        let res = conn.call(req.exchange, frame.clone(), write).await;
        match res {
            Ok(resp) => Ok(resp),
            Err(Error::Unavailable { .. }) if reused && !write => {
                // Pooled socket went stale while idle; reconnect once for idempotent reads.
                let (fresh, _) = self.acquire_lane(&pool, lane_idx, endpoint, true).await?;
                fresh.call(req.exchange, frame, false).await
            }
            Err(err) => Err(err),
        }
    }
    async fn refresh(&self, old: &Arc<PartitionMap>) -> Result<Arc<PartitionMap>> {
        let _lock = self.refresh.lock().await;
        let current = self.map.read().await.clone();
        if !Arc::ptr_eq(&current, old) {
            return Ok(current);
        }
        self.metrics
            .pm_map_refreshes_total
            .fetch_add(1, Ordering::Relaxed);
        let fresh = self.managers.directory().await?.map;
        if fresh.revision < current.revision {
            return StaleRouteSnafu.fail();
        }
        let fresh = Arc::new(fresh);
        *self.map.write().await = fresh.clone();
        Ok(fresh)
    }

    #[inline]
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
            self.metrics
                .local_requests_total
                .fetch_add(1, Ordering::Relaxed);
            return dispatcher.dispatch(req).await;
        }
        self.metrics
            .remote_requests_total
            .fetch_add(1, Ordering::Relaxed);
        let write = matches!(req.op, Operation::Write { .. });
        self.exchange_pooled(&server.endpoint, &req, write).await
    }

    #[inline]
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
                let sub_futs = groups.values().map(|(a, positions)| {
                    let request = Operation::MultiGet {
                        keys: positions.iter().map(|&i| keys[i].clone()).collect(),
                        read_time: *read_time,
                    };
                    async move {
                        let Response::Records(values) =
                            self.send(map, a, request, deadline).await?
                        else {
                            return UnavailableSnafu.fail();
                        };
                        if values.len() != positions.len() {
                            return UnavailableSnafu.fail();
                        }
                        Ok::<_, Error>((positions, values))
                    }
                });
                let batch_results = futures_util::future::try_join_all(sub_futs).await?;
                for (positions, values) in batch_results {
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
        if after.is_none() {
            self.metrics
                .scan_range_fanout_total
                .fetch_add(owners.len() as u64, Ordering::Relaxed);
        }
        self.metrics
            .scan_pages_total
            .fetch_add(1, Ordering::Relaxed);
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
            let mut route_retries = 0u32;
            let mut overloaded_retries = 0u32;
            loop {
                let res = if matches!(op, Operation::Scan { .. }) {
                    self.scan_page(&map, &op, after, deadline).await
                } else {
                    self.attempt(&map, &op, deadline).await
                };
                match res {
                    // `PartitionServer::dispatch` rejects `Overloaded` strictly pre-mutation via
                    // `try_acquire()`, so retrying with bounded jittered backoff within `deadline`
                    // is safe for reads, scans, and writes alike.
                    Err(e @ Error::Overloaded { .. }) => {
                        let rem = deadline.saturating_sub(now_ms()?);
                        if overloaded_retries < MAX_OVERLOADED_RETRIES && rem > 2 {
                            let cap = (OVERLOADED_BACKOFF_BASE_MS << overloaded_retries.min(5))
                                .min(OVERLOADED_BACKOFF_CAP_MS);
                            let half = (cap / 2).max(1);
                            let jitter = (Uuid::new_v4().as_u128() as u64) % (half + 1);
                            let delay_ms = (half + jitter).min(rem.saturating_sub(1));
                            overloaded_retries += 1;
                            self.metrics.retries_total.fetch_add(1, Ordering::Relaxed);
                            self.metrics
                                .overloaded_retries_total
                                .fetch_add(1, Ordering::Relaxed);
                            tokio::time::sleep(Duration::from_millis(delay_ms)).await;
                            continue;
                        }
                        if uncertain {
                            self.metrics
                                .unknown_outcome_total
                                .fetch_add(1, Ordering::Relaxed);
                            return UnknownOutcomeSnafu.fail();
                        }
                        return Err(e);
                    }
                    Err(Error::UnknownOutcome { .. }) if route_retries == 0 => {
                        route_retries += 1;
                        self.metrics.retries_total.fetch_add(1, Ordering::Relaxed);
                        self.metrics
                            .unknown_outcome_total
                            .fetch_add(1, Ordering::Relaxed);
                        uncertain = true;
                    }
                    Err(
                        Error::StaleRoute { .. }
                        | Error::Unavailable { .. }
                        | Error::Closed { .. }
                        | Error::WrongPartition { .. },
                    ) if route_retries == 0 => {
                        route_retries += 1;
                        self.metrics.retries_total.fetch_add(1, Ordering::Relaxed);
                        self.metrics
                            .stale_route_retries_total
                            .fetch_add(1, Ordering::Relaxed);
                        map = self.refresh(&map).await?;
                    }
                    Err(_) if uncertain => {
                        self.metrics
                            .unknown_outcome_total
                            .fetch_add(1, Ordering::Relaxed);
                        return UnknownOutcomeSnafu.fail();
                    }
                    Err(Error::StaleRoute { .. }) => {
                        self.metrics
                            .unavailable_total
                            .fetch_add(1, Ordering::Relaxed);
                        return UnavailableSnafu.fail();
                    }
                    Err(e @ Error::Unavailable { .. }) => {
                        self.metrics
                            .unavailable_total
                            .fetch_add(1, Ordering::Relaxed);
                        return Err(e);
                    }
                    other => return other,
                }
            }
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
            }) if q == query => (Some(assignment), read_time, local),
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

#[cfg(test)]
mod tests {
    use super::*;
    use crate::control::{PartitionSpec, Server};
    use tokio::net::TcpListener;

    #[tokio::test]
    async fn routed_client_reuses_pooled_ps_connection_and_recovers_on_idle_drop() {
        let auth = Auth::new(Uuid::new_v4().simple().to_string()).unwrap();
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let accepts = Arc::new(AtomicUsize::new(0));
        let server_accepts = Arc::clone(&accepts);
        let server_auth = auth.clone();
        let server_task = tokio::spawn(async move {
            // Connection 1 handles 2 requests on the same socket, then closes.
            let (mut io, _) = listener.accept().await.unwrap();
            server_accepts.fetch_add(1, Ordering::SeqCst);
            for rev in 1..=2u64 {
                let req = server_auth.receive_request(&mut io).await.unwrap();
                let resp = match req.op {
                    Operation::Write { .. } => Response::Revision(rev),
                    Operation::Get(_) => Response::Record(Some(Record {
                        value: (&b"pooled-ok"[..]).into(),
                        revision: rev,
                        expires_at_ms: None,
                    })),
                    _ => unreachable!(),
                };
                server_auth
                    .send_reply(
                        &mut io,
                        &Reply {
                            exchange: req.exchange,
                            result: Ok(resp),
                        },
                    )
                    .await
                    .unwrap();
            }
            drop(io);

            // Connection 2 handles the post-drop read after transparent reconnect.
            let (mut io, _) = listener.accept().await.unwrap();
            server_accepts.fetch_add(1, Ordering::SeqCst);
            let req = server_auth.receive_request(&mut io).await.unwrap();
            server_auth
                .send_reply(
                    &mut io,
                    &Reply {
                        exchange: req.exchange,
                        result: Ok(Response::Record(Some(Record {
                            value: (&b"reconnected-ok"[..]).into(),
                            revision: 3,
                            expires_at_ms: None,
                        }))),
                    },
                )
                .await
                .unwrap();
        });

        let range = RangePartition {
            id: PartitionId(1),
            table: TableId(1),
            lower: None,
            upper: None,
        };
        let server = Server {
            id: 1,
            incarnation: Uuid::new_v4(),
            endpoint: addr.to_string(),
        };
        let assignment = Assignment {
            range: range.clone(),
            generation: Uuid::new_v4(),
            server_id: 1,
            incarnation: server.incarnation,
            epoch: 1,
        };
        let mut map = PartitionMap {
            revision: 1,
            ..Default::default()
        };
        map.tables.insert(
            1,
            vec![PartitionSpec {
                range,
                generation: assignment.generation,
                binding: "file:///tmp/unused".into(),
                managed_failover: false,
            }],
        );
        map.servers.insert(1, server);
        map.routes.insert(1, assignment);

        let client = PartitionClient::routed(
            Managers {
                cluster: "test".into(),
                endpoints: vec!["127.0.0.1:1".into()],
                lifecycle_endpoints: vec!["127.0.0.1:2".into()],
            },
            map,
            None,
            auth,
            2_000,
        )
        .unwrap();

        let key = Key::new(TableId(1), 1, "pk", "row");
        assert_eq!(
            client
                .put(Uuid::new_v4(), key.clone(), (&b"v1"[..]).into())
                .await
                .unwrap(),
            1
        );
        let rec = client.get(&key).await.unwrap().unwrap();
        assert_eq!(rec.value.as_ref(), b"pooled-ok");
        assert_eq!(accepts.load(Ordering::SeqCst), 1);

        // Give server a moment to close connection 1, then verify transparent reconnect.
        tokio::time::sleep(Duration::from_millis(20)).await;
        let rec = client.get(&key).await.unwrap().unwrap();
        assert_eq!(rec.value.as_ref(), b"reconnected-ok");
        assert_eq!(accepts.load(Ordering::SeqCst), 2);
        server_task.await.unwrap();
    }

    struct FlakyOverloadDispatcher {
        remaining_overloads: AtomicUsize,
    }

    #[async_trait::async_trait]
    impl Dispatch for FlakyOverloadDispatcher {
        async fn dispatch(&self, req: Request) -> Result<Response> {
            if self
                .remaining_overloads
                .try_update(Ordering::SeqCst, Ordering::SeqCst, |n| n.checked_sub(1))
                .is_ok()
            {
                return OverloadedSnafu.fail();
            }
            match req.op {
                Operation::Write { .. } => Ok(Response::Revision(42)),
                Operation::Get(_) => Ok(Response::Record(Some(Record {
                    value: (&b"after-retry"[..]).into(),
                    revision: 42,
                    expires_at_ms: None,
                }))),
                _ => unreachable!(),
            }
        }
    }

    #[tokio::test]
    async fn router_retries_transient_overloaded_with_backoff_and_bounds_sustained_overload() {
        let auth = Auth::new(Uuid::new_v4().simple().to_string()).unwrap();
        let range = RangePartition {
            id: PartitionId(1),
            table: TableId(1),
            lower: None,
            upper: None,
        };
        let server = Server {
            id: 1,
            incarnation: Uuid::new_v4(),
            endpoint: "127.0.0.1:1".into(),
        };
        let assignment = Assignment {
            range: range.clone(),
            generation: Uuid::new_v4(),
            server_id: 1,
            incarnation: server.incarnation,
            epoch: 1,
        };
        let mut map = PartitionMap {
            revision: 1,
            ..Default::default()
        };
        map.tables.insert(
            1,
            vec![PartitionSpec {
                range,
                generation: assignment.generation,
                binding: "file:///tmp/unused".into(),
                managed_failover: false,
            }],
        );
        map.servers.insert(1, server.clone());
        map.routes.insert(1, assignment);

        let dispatcher = Arc::new(FlakyOverloadDispatcher {
            remaining_overloads: AtomicUsize::new(3),
        });
        let client = PartitionClient::routed(
            Managers {
                cluster: "test".into(),
                endpoints: vec!["127.0.0.1:1".into()],
                lifecycle_endpoints: vec!["127.0.0.1:2".into()],
            },
            map.clone(),
            Some((server.clone(), dispatcher.clone())),
            auth.clone(),
            2_000,
        )
        .unwrap();

        let key = Key::new(TableId(1), 6, "00Cclient", "p");
        assert_eq!(
            client
                .put(Uuid::new_v4(), key.clone(), (&b"v1"[..]).into())
                .await
                .unwrap(),
            42
        );
        dispatcher.remaining_overloads.store(2, Ordering::SeqCst);
        let rec = client.get(&key).await.unwrap().unwrap();
        assert_eq!(rec.value.as_ref(), b"after-retry");
        let snap = client.router_metrics().unwrap();
        assert_eq!(snap.overloaded_retries_total, 5);

        // Sustained overload beyond MAX_OVERLOADED_RETRIES / deadline surfaces Overloaded.
        let always_busy = Arc::new(FlakyOverloadDispatcher {
            remaining_overloads: AtomicUsize::new(100),
        });
        let tight_client = PartitionClient::routed(
            Managers {
                cluster: "test".into(),
                endpoints: vec!["127.0.0.1:1".into()],
                lifecycle_endpoints: vec!["127.0.0.1:2".into()],
            },
            map,
            Some((server, always_busy)),
            auth,
            120,
        )
        .unwrap();
        assert!(matches!(
            tight_client.get(&key).await,
            Err(Error::Overloaded { .. } | Error::Deadline { .. })
        ));
    }
}
