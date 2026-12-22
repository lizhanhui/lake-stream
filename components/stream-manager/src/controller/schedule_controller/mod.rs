//! Optional load balancing, subordinate to repair and evacuation. A durable
//! intent owns one expected epoch; its recovery never depends on live traffic.
mod planner;
use crate::{
    metadata::{
        NodeRow,
        schedule::{Fence, Intent, Member},
    },
    store::StreamManagerStore,
};
use common::{
    errors::StorageError,
    schedule::{LoadReport, ScheduleConfig, ScheduleMode, WINDOW_SECS},
    types::{Epoch, NodeState, StorageClass, StreamId},
};
use parking_lot::Mutex;
use planner::{Candidate, Pool, Sample};
use std::{
    collections::{BTreeMap, HashMap},
    sync::{Arc, atomic::Ordering},
    time::{Duration, Instant},
};
use tokio::task::JoinHandle;

#[derive(Default)]
pub(crate) struct ScheduleController {
    pub config: ScheduleConfig,
    samples: Mutex<HashMap<String, Sample>>,
    state: Mutex<History>,
}

#[derive(Default)]
struct History {
    members: Vec<Member>,
    stable_since: Option<Instant>,
    last_sequences: Vec<u64>,
    high: u8,
    last_start: Option<Instant>,
    last_nodes: HashMap<String, Instant>,
    failures: u8,
    cursor: usize,
    previous_skew: Option<u128>,
    misses: u8,
}

impl History {
    fn eligible(&mut self, pool: &Pool, budget: u64, now: Instant) -> bool {
        let members = pool
            .values()
            .map(|(n, _)| Member::from(n))
            .collect::<Vec<_>>();
        if members != self.members {
            self.members = members;
            self.stable_since = Some(now);
            self.high = 0;
            self.last_sequences.clear();
            self.previous_skew = None;
        }
        let seq: Vec<_> = pool.values().map(|(_, s)| s.load.sequence).collect();
        if self.last_sequences.iter().zip(&seq).any(|(a, b)| a >= b) {
            return false;
        }
        self.last_sequences = seq;
        let min = pool.values().map(|(_, s)| s.ingest).min().unwrap_or(0);
        let max = pool.values().map(|(_, s)| s.ingest).max().unwrap_or(0);
        let spread = (max - min) as u128 * 100;
        let budget = budget as u128;
        if spread >= 25 * budget && max as u128 * 100 >= 60 * budget {
            self.high = self.high.saturating_add(1);
        } else if self.high < 3 || spread <= 12 * budget || (max as u128) * 100 < 50 * budget {
            self.high = 0;
        }
        if self.high < 3
            || self
                .stable_since
                .is_none_or(|t| now.duration_since(t) < Duration::from_secs(60))
            || self
                .last_start
                .is_some_and(|t| now.duration_since(t) < Duration::from_secs(60))
        {
            return false;
        }
        if let Some(prior) = self.previous_skew.take() {
            self.misses = if spread >= prior {
                self.misses.saturating_add(1)
            } else {
                0
            };
        }
        self.misses < 2 && self.failures < 2
    }
}

impl ScheduleController {
    pub(crate) fn heartbeat(
        &self,
        node: &str,
        raw: Option<&[u8]>,
        available: u64,
    ) -> Option<bytes::Bytes> {
        if self.config.mode == ScheduleMode::Off {
            return None;
        }
        if let Some(mut load) = raw.and_then(LoadReport::decode) {
            load.impaired |= available == 0;
            let mut cache = self.samples.lock();
            let now = Instant::now();
            if let Some(sample) = Sample::next(cache.get(node), load, now) {
                cache.insert(node.to_owned(), sample);
            }
        }
        Some(bytes::Bytes::from_static(common::schedule::REQUEST))
    }

    pub(crate) fn forget(&self, node: &str) {
        self.samples.lock().remove(node);
    }

    fn pool(&self, sm: &StreamManagerStore, nodes: &[NodeRow]) -> Option<Pool> {
        let mut cache = self.samples.lock();
        cache.retain(|_, s| s.at.elapsed() < Duration::from_secs(2 * WINDOW_SECS));
        let mut pool = BTreeMap::new();
        for n in nodes {
            let s = cache.get(&n.node_id)?;
            if n.state != NodeState::Alive
                || sm.is_node_suspect(&n.addr)
                || s.load.incarnation != n.incarnation_id
                || s.load.impaired
                || s.windows < 3
                || s.load.arena_limit == 0
                || pool
                    .insert(n.addr.clone(), (n.clone(), s.clone()))
                    .is_some()
            {
                return None;
            }
        }
        Some(pool)
    }

    async fn plan(
        &self,
        sm: &StreamManagerStore,
        c: &Candidate,
        pool: &Pool,
    ) -> Result<Option<Intent>, StorageError> {
        let sid = StreamId(c.row.stream);
        let epoch = Epoch(c.row.epoch);
        let Some(ctx) = sm.store.get_seal_context(sid, epoch).await? else {
            return Ok(None);
        };
        let rf = ctx.stream.replication_factor as usize;
        if ctx.current_epoch != epoch
            || !ctx.is_epoch_ready
            || !ctx.has_active_extent
            || ctx.stream.storage_class != StorageClass::S3
            || rf < 2
            || rf >= pool.len()
            || ctx
                .active_extent
                .as_ref()
                .is_none_or(|e| e.epoch != epoch || e.extent_id.0 != c.row.extent)
        {
            return Ok(None);
        }
        let Some(advance) = sm.store.get_advance_transition(sid, epoch).await? else {
            return Ok(None);
        };
        if !advance.is_ready() || !advance.is_terminal() || advance.created_age_ms < 1_800_000 {
            return Ok(None);
        }
        let mut replicas = sm.store.get_replicas_with_liveness(sid, epoch).await?;
        replicas.sort_by_key(|r| r.role);
        if replicas.len() != rf
            || replicas
                .iter()
                .enumerate()
                .any(|(i, r)| !r.is_alive || r.role as usize != i)
        {
            return Ok(None);
        }
        let old: Vec<_> = replicas.into_iter().map(|r| r.node_addr).collect();
        let reserve = ctx.stream.max_extent_capacity as u64
            * if ctx.stream.enable_extent_pool { 2 } else { 1 };
        let Some(next) = planner::placement(&self.config, pool, c, &old, reserve) else {
            return Ok(None);
        };
        Ok(Some(Intent {
            stream: sid.0,
            epoch: epoch.0,
            old: old.iter().map(|a| Member::from(&pool[a].0)).collect(),
            desired: next.into_iter().map(Member::from).collect(),
            started_ms: common::producer_state::unix_now_ms(),
        }))
    }

    pub(crate) async fn reconcile(
        &self,
        sm: &StreamManagerStore,
        leader: String,
        quiet: bool,
    ) -> Result<(), StorageError> {
        let (generation, intent) = sm.store.schedule_state(&leader).await?;
        sm.metrics()
            .schedule_inflight
            .store(u64::from(intent.is_some()), Ordering::Relaxed);
        if let Some(intent) = intent {
            let sid = StreamId(intent.stream);
            let Some(permit) = sm.stream_gate.try_acquire(sid) else {
                return Ok(());
            };
            let fence = Fence {
                leader,
                generation,
                intent,
            };
            if sm.store.get_stream(sid).await?.is_none() {
                sm.store.set_schedule_intent(&fence, true).await?;
                return Ok(());
            }
            let epoch = sm.store.get_stream_epoch(sid).await?;
            if epoch.0 == fence.intent.epoch {
                // A lost prepare response is indistinguishable from an unsent
                // prepare. Finish exactly this epoch, even if now disabled.
                sm.schedule_locked(&permit, &fence).await?;
            }
            return self.finish(sm, &fence).await;
        }
        if !quiet || self.config.mode == ScheduleMode::Off {
            return Ok(());
        }
        sm.metrics()
            .schedule_evaluations
            .fetch_add(1, Ordering::Relaxed);
        if sm.store.has_any_draining_node().await?
            || !sm.store.list_non_terminal_transitions(1).await?.is_empty()
        {
            return Ok(());
        }
        let nodes = sm.store.get_alive_nodes().await?;
        let Some(pool) = self.pool(sm, &nodes) else {
            self.state.lock().high = 0;
            return Ok(());
        };
        let now = Instant::now();
        let mut choices = planner::candidates(&self.config, &pool);
        {
            let mut state = self.state.lock();
            if !state.eligible(&pool, self.config.ingest_bytes_per_sec, now) {
                return Ok(());
            }
            state
                .last_nodes
                .retain(|_, at| now.duration_since(*at) < Duration::from_secs(120));
            choices.retain(|c| {
                !state.last_nodes.contains_key(&c.source)
                    && !state.last_nodes.contains_key(&c.target)
            });
            if choices.is_empty() {
                return Ok(());
            }
            let offset = state.cursor % choices.len();
            choices.rotate_left(offset);
            state.cursor = (offset + 8) % choices.len();
        }
        for c in choices.into_iter().take(8) {
            let Some(permit) = sm.stream_gate.try_acquire(StreamId(c.row.stream)) else {
                continue;
            };
            let Ok(plan) = tokio::time::timeout_at(
                (now + Duration::from_millis(100)).into(),
                self.plan(sm, &c, &pool),
            )
            .await
            else {
                break;
            };
            let Some(intent) = plan? else { continue };
            sm.metrics()
                .schedule_proposals
                .fetch_add(1, Ordering::Relaxed);
            log::info!(
                "schedule {:?}: stream={} epoch={} role={} {} -> {} bytes/s={}",
                self.config.mode,
                intent.stream,
                intent.epoch,
                c.row.role,
                c.source,
                c.target,
                c.row.rate
            );
            if self.config.mode != ScheduleMode::Enforce {
                return Ok(());
            }
            let alive: HashMap<_, _> = nodes.iter().map(|n| (n.addr.as_str(), n)).collect();
            let cache = tokio::sync::Mutex::new(HashMap::new());
            for m in intent.old.iter().chain(&intent.desired) {
                if !sm
                    .is_alive_peer_reachable_cached(&m.addr, &alive, &cache)
                    .await
                {
                    return Ok(());
                }
            }
            let fresh = sm.store.get_alive_nodes().await?;
            let Some(new_pool) = self.pool(sm, &fresh) else {
                return Ok(());
            };
            if new_pool.len() != pool.len()
                || pool.iter().any(|(addr, (n, s))| {
                    new_pool.get(addr).is_none_or(|(nn, ss)| {
                        n.incarnation_id != nn.incarnation_id || s.load.sequence != ss.load.sequence
                    })
                })
                || now.elapsed() > Duration::from_secs(WINDOW_SECS)
            {
                return Ok(());
            }
            let fence = Fence {
                leader,
                generation,
                intent,
            };
            if !sm.store.set_schedule_intent(&fence, false).await? {
                return Ok(());
            }
            sm.metrics()
                .schedule_attempts
                .fetch_add(1, Ordering::Relaxed);
            sm.metrics().schedule_inflight.store(1, Ordering::Relaxed);
            {
                let mut state = self.state.lock();
                state.high = 0;
                state.cursor = 0;
                state.last_start = Some(now);
                state.last_nodes.insert(c.source, now);
                state.last_nodes.insert(c.target, now);
                let rates = pool.values().map(|(_, s)| s.ingest);
                state.previous_skew = Some(
                    (rates.clone().max().unwrap_or(0) - rates.min().unwrap_or(0)) as u128 * 100,
                );
            }
            sm.schedule_locked(&permit, &fence).await?;
            return self.finish(sm, &fence).await;
        }
        Ok(())
    }

    async fn finish(&self, sm: &StreamManagerStore, fence: &Fence) -> Result<(), StorageError> {
        let sid = StreamId(fence.intent.stream);
        let epoch = sm.store.get_stream_epoch(sid).await?;
        if epoch.0 <= fence.intent.epoch {
            return Ok(());
        }
        let Some(winner) = sm.store.get_advance_transition(sid, epoch).await? else {
            return Ok(());
        };
        if !winner.is_terminal()
            || !winner.is_ready()
            || !sm
                .store
                .list_pending_phase2_up_to_epoch(sid, epoch)
                .await?
                .is_empty()
        {
            return Ok(());
        }
        let mut replicas = sm.store.get_replicas(sid, epoch).await?;
        replicas.sort_by_key(|r| r.role);
        let matched = epoch.0 == fence.intent.epoch + 1
            && replicas.iter().map(|r| &r.node_addr).eq(fence
                .intent
                .desired
                .iter()
                .map(|m| &m.addr));
        if sm.store.set_schedule_intent(fence, true).await? {
            sm.metrics().schedule_inflight.store(0, Ordering::Relaxed);
            if matched {
                sm.metrics()
                    .schedule_completed
                    .fetch_add(1, Ordering::Relaxed);
            }
            let mut h = self.state.lock();
            h.failures = if matched {
                0
            } else {
                h.failures.saturating_add(1)
            };
            h.last_start = Some(Instant::now());
            h.high = 0;
            log::info!("scheduled seal settled stream={sid} epoch={epoch} matched={matched}");
        }
        Ok(())
    }
}

/// One bounded worker; never make EN I/O part of the liveness pass. Dropping
/// the worker cannot lose a prepare because claiming the intent precedes it.
#[derive(Default)]
pub(super) struct Worker {
    task: Option<JoinHandle<()>>,
    last: Option<Instant>,
}
impl Worker {
    pub(super) fn stop(&mut self, sm: &StreamManagerStore) {
        if let Some(task) = self.task.take() {
            task.abort();
        }
        self.last = None;
        sm.scheduler.samples.lock().clear();
        *sm.scheduler.state.lock() = History::default();
    }
    pub(super) fn tick(&mut self, sm: &Arc<StreamManagerStore>, leader: &str, quiet: bool) {
        if self.task.as_ref().is_some_and(|t| !t.is_finished())
            || self
                .last
                .is_some_and(|t| t.elapsed() < Duration::from_secs(WINDOW_SECS))
        {
            return;
        }
        self.last = Some(Instant::now());
        let sm = sm.clone();
        let leader = leader.to_owned();
        self.task = Some(tokio::spawn(async move {
            if let Err(e) = sm.scheduler.reconcile(&sm, leader, quiet).await {
                sm.metrics().schedule_errors.fetch_add(1, Ordering::Relaxed);
                log::warn!("schedule pass failed: {e}");
            }
        }));
    }
}
impl Drop for Worker {
    fn drop(&mut self) {
        if let Some(t) = self.task.take() {
            t.abort();
        }
    }
}
