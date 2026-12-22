//! Optional load balancing, subordinate to repair and evacuation. A durable
//! intent owns one expected epoch; its recovery never depends on live traffic.
mod planner;

pub(crate) use planner::collisions;

use crate::{
    metadata::{
        NodeRow,
        schedule::{Fence, Intent, Member, next_attempt_id},
    },
    metrics::{ScheduleAttemptResult, ScheduleSkipReason},
    router::LeaderLeaseState,
    store::StreamManagerStore,
};
use common::{
    errors::StorageError,
    schedule::{LoadReport, ScheduleConfig, ScheduleMode, WINDOW_SECS},
    types::{Epoch, NodeState, StorageClass, StreamId},
};
use parking_lot::Mutex;
use planner::{Candidate, Pool, Sample, variance_scaled};
use std::{
    collections::{BTreeMap, HashMap},
    sync::{Arc, atomic::Ordering},
    time::{Duration, Instant},
};
use tokio::task::JoinHandle;

const JOIN_WARMUP: Duration = Duration::from_secs(60);
/// On takeover, wait at least the longest lost node/cluster cooldown (§7).
const TAKEOVER_COOLDOWN: Duration = Duration::from_secs(120);
const START_COOLDOWN: Duration = Duration::from_secs(60);
const NODE_COOLDOWN: Duration = Duration::from_secs(120);
const STREAM_COOLDOWN: Duration = Duration::from_secs(1_800);
const MIN_EPOCH_AGE_MS: i64 = 600_000;
const MAX_BACKOFF_SECS: u64 = 900;
const STUCK_INTENT_AGE_SECS: u64 = 300;
const MAX_PLAN_CANDIDATES_PER_TICK: usize = 32;

#[derive(Default)]
pub(crate) struct ScheduleController {
    pub config: ScheduleConfig,
    samples: Mutex<HashMap<String, Sample>>,
    state: Mutex<History>,
}

#[derive(Default)]
struct History {
    leader_since: Option<Instant>,
    members: Vec<Member>,
    stable_since: Option<Instant>,
    last_sequences: Vec<u64>,
    high: u8,
    last_start: Option<Instant>,
    last_nodes: HashMap<String, Instant>,
    last_streams: HashMap<u32, Instant>,
    failures: u8,
    previous_variance: Option<u128>,
    misses: u8,
    backoff_until: Option<Instant>,
    backoff_shift: u32,
}

impl History {
    fn new_for_leader(now: Instant) -> Self {
        Self {
            leader_since: Some(now),
            ..Default::default()
        }
    }

    fn record_error(&mut self, now: Instant) {
        self.failures = self.failures.saturating_add(1);
        let delay_secs = WINDOW_SECS
            .saturating_mul(
                1u64.checked_shl(self.backoff_shift.min(10))
                    .unwrap_or(u64::MAX),
            )
            .min(MAX_BACKOFF_SECS);
        self.backoff_shift = self.backoff_shift.saturating_add(1).min(10);
        self.backoff_until = Some(now + Duration::from_secs(delay_secs));
        self.last_start = Some(now);
        self.high = 0;
    }

    fn record_settled(&mut self, matched: bool, stream_id: u32, now: Instant) {
        self.backoff_shift = 0;
        self.backoff_until = None;
        self.failures = if matched {
            0
        } else {
            self.failures.saturating_add(1)
        };
        self.last_start = Some(now);
        self.last_streams.insert(stream_id, now);
        self.high = 0;
    }

    fn is_backing_off(&self, now: Instant) -> bool {
        self.backoff_until.is_some_and(|until| now < until)
    }

    fn eligible(
        &mut self,
        pool: &Pool,
        budget: u64,
        now: Instant,
    ) -> Result<(), ScheduleSkipReason> {
        let members = pool
            .values()
            .map(|(n, _)| Member::from(n))
            .collect::<Vec<_>>();
        if members != self.members {
            self.members = members;
            self.stable_since = Some(now);
            self.high = 0;
            self.last_sequences.clear();
            self.previous_variance = None;
        }
        let seq: Vec<_> = pool.values().map(|(_, s)| s.load.sequence).collect();
        if self.last_sequences.len() == seq.len()
            && self.last_sequences.iter().zip(&seq).any(|(a, b)| a >= b)
        {
            return Err(ScheduleSkipReason::Stale);
        }
        self.last_sequences = seq;

        let min = pool.values().map(|(_, s)| s.ingest).min().unwrap_or(0);
        let max = pool.values().map(|(_, s)| s.ingest).max().unwrap_or(0);
        let spread = u128::from(max.saturating_sub(min)) * 100;
        let budget_u128 = u128::from(budget);

        if spread >= 25 * budget_u128 && u128::from(max) * 100 >= 60 * budget_u128 {
            self.high = self.high.saturating_add(1);
        } else if self.high < 3
            || spread <= 12 * budget_u128
            || u128::from(max) * 100 < 50 * budget_u128
        {
            self.high = 0;
        }

        if self.misses >= 2 || self.failures >= 2 {
            return Err(ScheduleSkipReason::Paused);
        }
        if self.is_backing_off(now) {
            return Err(ScheduleSkipReason::Cooldown);
        }
        if self
            .leader_since
            .is_some_and(|t| now.duration_since(t) < TAKEOVER_COOLDOWN)
        {
            return Err(ScheduleSkipReason::Warming);
        }
        if self
            .stable_since
            .is_none_or(|t| now.duration_since(t) < JOIN_WARMUP)
        {
            return Err(ScheduleSkipReason::Warming);
        }
        if self
            .last_start
            .is_some_and(|t| now.duration_since(t) < START_COOLDOWN)
        {
            return Err(ScheduleSkipReason::Cooldown);
        }
        if self.high < 3 {
            return Err(
                if spread <= 12 * budget_u128 || u128::from(max) * 100 < 50 * budget_u128 {
                    ScheduleSkipReason::NoGain
                } else {
                    ScheduleSkipReason::Warming
                },
            );
        }
        if let Some(prior_v) = self.previous_variance.take() {
            let current_v = variance_scaled(pool);
            self.misses = if current_v >= prior_v {
                self.misses.saturating_add(1)
            } else {
                0
            };
        }
        if self.misses >= 2 {
            return Err(ScheduleSkipReason::Paused);
        }
        Ok(())
    }
}

impl ScheduleController {
    pub(crate) fn heartbeat(
        &self,
        node: &str,
        raw: Option<&[u8]>,
        available: u64,
        total: u64,
    ) -> Option<bytes::Bytes> {
        if self.config.mode == ScheduleMode::Off {
            return None;
        }
        if let Some(mut load) = raw.and_then(LoadReport::decode) {
            let low_mem =
                available == 0 || (total > 0 && u128::from(available) * 10 < u128::from(total));
            load.impaired |= low_mem;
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

    fn pool(
        &self,
        sm: &StreamManagerStore,
        nodes: &[NodeRow],
        now: Instant,
    ) -> (Option<Pool>, u64) {
        let mut cache = self.samples.lock();
        cache.retain(|_, s| {
            now.saturating_duration_since(s.at) < Duration::from_secs(2 * WINDOW_SECS)
        });
        if nodes.is_empty() {
            return (None, 0);
        }
        let fresh_count = nodes
            .iter()
            .filter(|n| {
                cache
                    .get(&n.node_id)
                    .is_some_and(|s| s.load.incarnation == n.incarnation_id)
            })
            .count();
        let coverage_bps = (fresh_count as u64).saturating_mul(10_000) / (nodes.len() as u64);

        let mut pool = BTreeMap::new();
        for n in nodes {
            let Some(s) = cache.get(&n.node_id) else {
                return (None, coverage_bps);
            };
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
                return (None, coverage_bps);
            }
        }
        (Some(pool), coverage_bps)
    }

    async fn plan(
        &self,
        sm: &StreamManagerStore,
        c: &Candidate,
        pool: &Pool,
        leader: &str,
        generation: u64,
    ) -> Result<Result<Intent, ScheduleSkipReason>, StorageError> {
        let sid = StreamId(c.row.stream);
        let epoch = Epoch(c.row.epoch);
        let Some(ctx) = sm.store.get_seal_context(sid, epoch).await? else {
            return Ok(Err(ScheduleSkipReason::Stale));
        };
        let rf = ctx.stream.replication_factor as usize;
        if ctx.stream.storage_class != StorageClass::S3 || rf < 2 || rf >= pool.len() {
            return Ok(Err(ScheduleSkipReason::Unsupported));
        }
        if ctx.current_epoch != epoch
            || !ctx.is_epoch_ready
            || !ctx.has_active_extent
            || ctx
                .active_extent
                .as_ref()
                .is_none_or(|e| e.epoch != epoch || e.extent_id.0 != c.row.extent)
        {
            return Ok(Err(ScheduleSkipReason::Stale));
        }
        let Some(advance) = sm.store.get_advance_transition(sid, epoch).await? else {
            return Ok(Err(ScheduleSkipReason::Stale));
        };
        if !advance.is_ready() || !advance.is_terminal() {
            return Ok(Err(ScheduleSkipReason::Recovery));
        }
        if advance.created_age_ms < MIN_EPOCH_AGE_MS {
            return Ok(Err(ScheduleSkipReason::Cooldown));
        }
        let mut replicas = sm.store.get_replicas_with_liveness(sid, epoch).await?;
        replicas.sort_by_key(|r| r.role);
        if replicas.len() != rf
            || replicas
                .iter()
                .enumerate()
                .any(|(i, r)| !r.is_alive || r.role as usize != i)
        {
            return Ok(Err(ScheduleSkipReason::Recovery));
        }
        let old: Vec<_> = replicas.into_iter().map(|r| r.node_addr).collect();
        let reserve = u64::from(ctx.stream.max_extent_capacity)
            * if ctx.stream.enable_extent_pool { 2 } else { 1 };
        let next = match planner::placement(&self.config, pool, c, &old, reserve) {
            Ok(nodes) => nodes,
            Err(reason) => return Ok(Err(reason)),
        };
        Ok(Ok(Intent {
            attempt_id: next_attempt_id(),
            stream: sid.0,
            epoch: epoch.0,
            role: c.row.role,
            old: old.iter().map(|a| Member::from(&pool[a].0)).collect(),
            desired: next.into_iter().map(Member::from).collect(),
            origin_leader: leader.to_owned(),
            origin_generation: generation,
            started_ms: common::producer_state::unix_now_ms(),
        }))
    }

    #[cfg(test)]
    pub(crate) async fn reconcile(
        &self,
        sm: &StreamManagerStore,
        leader: String,
        quiet: bool,
    ) -> Result<(), StorageError> {
        self.reconcile_inner(sm, leader, None, false, quiet, Instant::now())
            .await
    }

    pub(crate) async fn reconcile_with_lease(
        &self,
        sm: &StreamManagerStore,
        leader: String,
        leader_lease: Arc<LeaderLeaseState>,
        is_raft: bool,
        quiet: bool,
    ) -> Result<(), StorageError> {
        self.reconcile_inner(
            sm,
            leader,
            Some(&leader_lease),
            is_raft,
            quiet,
            Instant::now(),
        )
        .await
    }

    async fn reconcile_inner(
        &self,
        sm: &StreamManagerStore,
        leader: String,
        leader_lease: Option<&LeaderLeaseState>,
        is_raft: bool,
        quiet: bool,
        now: Instant,
    ) -> Result<(), StorageError> {
        let still_leader = || match leader_lease {
            Some(lease) if is_raft => lease.is_leader(),
            Some(lease) => lease.has_valid_mysql_lease(),
            None => true,
        };
        if !still_leader() {
            return Ok(());
        }

        let (generation, intent) = sm.store.schedule_state(&leader).await?;
        let metrics = sm.metrics();
        metrics
            .schedule_inflight
            .store(u64::from(intent.is_some()), Ordering::Relaxed);
        if let Some(intent) = intent {
            let age_secs =
                common::producer_state::unix_now_ms().saturating_sub(intent.started_ms) / 1000;
            metrics
                .schedule_intent_age_seconds
                .store(age_secs, Ordering::Relaxed);
            if age_secs >= STUCK_INTENT_AGE_SECS {
                log::warn!(
                    "scheduled seal intent stuck: attempt={} stream={} epoch={} age_secs={}",
                    intent.attempt_id,
                    intent.stream,
                    intent.epoch,
                    age_secs
                );
            }
            if self.state.lock().is_backing_off(now) {
                metrics.record_schedule_skip(ScheduleSkipReason::Cooldown);
                return Ok(());
            }
            let sid = StreamId(intent.stream);
            let Some(permit) = sm.stream_gate.try_acquire(sid) else {
                metrics.record_schedule_skip(ScheduleSkipReason::Busy);
                return Ok(());
            };
            let fence = Fence {
                leader,
                generation,
                intent,
            };
            if sm.store.get_stream(sid).await?.is_none() {
                if sm.store.set_schedule_intent(&fence, true).await? {
                    metrics.schedule_inflight.store(0, Ordering::Relaxed);
                    metrics
                        .schedule_intent_age_seconds
                        .store(0, Ordering::Relaxed);
                    self.state.lock().record_settled(false, sid.0, now);
                }
                return Ok(());
            }
            let epoch = sm.store.get_stream_epoch(sid).await?;
            if epoch.0 == fence.intent.epoch {
                // If another controller put this epoch into SealedOnly or
                // unready state, wait for mandatory recovery to advance the
                // epoch rather than error-looping.
                if let Some(ctx) = sm.store.get_seal_context(sid, epoch).await?
                    && (!ctx.is_epoch_ready || !ctx.has_active_extent)
                {
                    metrics.record_schedule_skip(ScheduleSkipReason::Recovery);
                    return Ok(());
                }
                if !still_leader() {
                    return Ok(());
                }
                // A lost prepare response is indistinguishable from an unsent
                // prepare. Finish exactly this epoch, even if now disabled.
                if let Err(e) = sm.schedule_locked(&permit, &fence).await {
                    self.state.lock().record_error(now);
                    metrics.record_schedule_attempt_outcome(
                        ScheduleAttemptResult::Error,
                        fence.intent.role,
                        None,
                    );
                    return Err(e);
                }
            }
            return self.finish(sm, &fence, now).await;
        }
        metrics
            .schedule_intent_age_seconds
            .store(0, Ordering::Relaxed);

        if self.config.mode == ScheduleMode::Off {
            return Ok(());
        }
        metrics.schedule_evaluations.fetch_add(1, Ordering::Relaxed);
        if !quiet {
            metrics.record_schedule_skip(ScheduleSkipReason::Recovery);
            return Ok(());
        }
        if sm.store.has_any_draining_node().await?
            || !sm.store.list_non_terminal_transitions(1).await?.is_empty()
        {
            metrics.record_schedule_skip(ScheduleSkipReason::Recovery);
            return Ok(());
        }

        let nodes = sm.store.get_alive_nodes().await?;
        let (maybe_pool, coverage_bps) = self.pool(sm, &nodes, now);
        metrics
            .schedule_observation_coverage_bps
            .store(coverage_bps, Ordering::Relaxed);
        let Some(pool) = maybe_pool else {
            self.state.lock().high = 0;
            metrics.record_schedule_skip(if coverage_bps < 10_000 {
                ScheduleSkipReason::Stale
            } else {
                ScheduleSkipReason::Warming
            });
            return Ok(());
        };

        let min_rate = pool.values().map(|(_, s)| s.ingest).min().unwrap_or(0);
        let max_rate = pool.values().map(|(_, s)| s.ingest).max().unwrap_or(0);
        let spread_bps = if self.config.ingest_bytes_per_sec > 0 {
            (u128::from(max_rate.saturating_sub(min_rate)) * 10_000
                / u128::from(self.config.ingest_bytes_per_sec))
            .min(u128::from(u64::MAX)) as u64
        } else {
            0
        };
        metrics
            .schedule_spread_bps
            .store(spread_bps, Ordering::Relaxed);

        {
            let mut state = self.state.lock();
            if let Err(reason) = state.eligible(&pool, self.config.ingest_bytes_per_sec, now) {
                metrics.record_schedule_skip(reason);
                return Ok(());
            }
        }

        let primary_counts = sm.store.get_primary_counts_by_addr().await?;
        let (mut choices, empty_reason) = planner::candidates(&self.config, &pool, &primary_counts);
        if choices.is_empty() {
            if let Some(reason) = empty_reason {
                metrics.record_schedule_skip(reason);
            }
            return Ok(());
        }
        {
            let mut state = self.state.lock();
            state
                .last_nodes
                .retain(|_, at| now.saturating_duration_since(*at) < NODE_COOLDOWN);
            state
                .last_streams
                .retain(|_, at| now.saturating_duration_since(*at) < STREAM_COOLDOWN);
            choices.retain(|c| {
                !state.last_nodes.contains_key(&c.source)
                    && !state.last_nodes.contains_key(&c.target)
                    && !state.last_streams.contains_key(&c.row.stream)
            });
            if choices.is_empty() {
                metrics.record_schedule_skip(ScheduleSkipReason::Cooldown);
                return Ok(());
            }
        }

        let mut last_skip: Option<ScheduleSkipReason> = None;
        for c in choices.into_iter().take(MAX_PLAN_CANDIDATES_PER_TICK) {
            let Some(permit) = sm.stream_gate.try_acquire(StreamId(c.row.stream)) else {
                last_skip = Some(ScheduleSkipReason::Busy);
                continue;
            };
            let Ok(plan_res) = tokio::time::timeout_at(
                (now + Duration::from_millis(100)).into(),
                self.plan(sm, &c, &pool, &leader, generation),
            )
            .await
            else {
                break;
            };
            let intent = match plan_res? {
                Ok(intent) => intent,
                Err(reason) => {
                    last_skip = Some(reason);
                    continue;
                }
            };
            metrics.schedule_proposals.fetch_add(1, Ordering::Relaxed);
            log::info!(
                "schedule {:?}: attempt={} stream={} epoch={} role={} {} -> {} bytes/s={} gain={}",
                self.config.mode,
                intent.attempt_id,
                intent.stream,
                intent.epoch,
                c.row.role,
                c.source,
                c.target,
                c.row.rate,
                c.gain
            );
            if self.config.mode != ScheduleMode::Enforce {
                return Ok(());
            }
            if !still_leader() {
                return Ok(());
            }
            let alive: HashMap<_, _> = nodes.iter().map(|n| (n.addr.as_str(), n)).collect();
            let cache = tokio::sync::Mutex::new(HashMap::new());
            for m in intent.old.iter().chain(&intent.desired) {
                if !sm
                    .is_alive_peer_reachable_cached(&m.addr, &alive, &cache)
                    .await
                {
                    metrics.record_schedule_skip(ScheduleSkipReason::Stale);
                    return Ok(());
                }
            }
            let fresh = sm.store.get_alive_nodes().await?;
            let (Some(new_pool), _) = self.pool(sm, &fresh, Instant::now()) else {
                metrics.record_schedule_skip(ScheduleSkipReason::Stale);
                return Ok(());
            };
            if new_pool.len() != pool.len()
                || pool.iter().any(|(addr, (n, s))| {
                    new_pool.get(addr).is_none_or(|(nn, ss)| {
                        n.incarnation_id != nn.incarnation_id || s.load.sequence != ss.load.sequence
                    })
                })
                || now.elapsed() > Duration::from_secs(WINDOW_SECS)
                || !still_leader()
            {
                metrics.record_schedule_skip(ScheduleSkipReason::Stale);
                return Ok(());
            }
            let fence = Fence {
                leader,
                generation,
                intent,
            };
            if !sm.store.set_schedule_intent(&fence, false).await? {
                metrics.record_schedule_skip(ScheduleSkipReason::Busy);
                return Ok(());
            }
            metrics.schedule_attempts.fetch_add(1, Ordering::Relaxed);
            metrics.schedule_inflight.store(1, Ordering::Relaxed);
            {
                let mut state = self.state.lock();
                state.high = 0;
                state.last_start = Some(now);
                state.last_nodes.insert(c.source, now);
                state.last_nodes.insert(c.target, now);
                state.last_streams.insert(fence.intent.stream, now);
                state.previous_variance = Some(variance_scaled(&pool));
            }
            if let Err(e) = sm.schedule_locked(&permit, &fence).await {
                self.state.lock().record_error(Instant::now());
                metrics.record_schedule_attempt_outcome(
                    ScheduleAttemptResult::Error,
                    fence.intent.role,
                    None,
                );
                return Err(e);
            }
            return self.finish(sm, &fence, Instant::now()).await;
        }
        if let Some(reason) = last_skip {
            metrics.record_schedule_skip(reason);
        }
        Ok(())
    }

    async fn finish(
        &self,
        sm: &StreamManagerStore,
        fence: &Fence,
        now: Instant,
    ) -> Result<(), StorageError> {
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
        let alive_by_addr: HashMap<String, u64> = sm
            .store
            .get_alive_nodes()
            .await?
            .into_iter()
            .map(|n| (n.addr, n.incarnation_id))
            .collect();
        let exact_epoch = epoch.0 == fence.intent.epoch + 1;
        let matched = exact_epoch
            && replicas.len() == fence.intent.desired.len()
            && replicas.iter().zip(&fence.intent.desired).all(|(r, m)| {
                r.node_addr == m.addr && alive_by_addr.get(&r.node_addr) == Some(&m.incarnation)
            });
        if sm.store.set_schedule_intent(fence, true).await? {
            let metrics = sm.metrics();
            metrics.schedule_inflight.store(0, Ordering::Relaxed);
            metrics
                .schedule_intent_age_seconds
                .store(0, Ordering::Relaxed);
            let duration_ms =
                common::producer_state::unix_now_ms().saturating_sub(fence.intent.started_ms);
            let outcome = if matched {
                metrics.schedule_completed.fetch_add(1, Ordering::Relaxed);
                ScheduleAttemptResult::Activated
            } else if !exact_epoch {
                ScheduleAttemptResult::Superseded
            } else {
                ScheduleAttemptResult::Fallback
            };
            metrics.record_schedule_attempt_outcome(outcome, fence.intent.role, Some(duration_ms));
            self.state
                .lock()
                .record_settled(matched, fence.intent.stream, now);
            log::info!(
                "scheduled seal settled attempt={} stream={sid} epoch={epoch} matched={matched} outcome={outcome:?} duration_ms={duration_ms}",
                fence.intent.attempt_id
            );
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
        *sm.scheduler.state.lock() = History::new_for_leader(Instant::now());
    }

    pub(super) fn tick(
        &mut self,
        sm: &Arc<StreamManagerStore>,
        leader: &str,
        leader_lease: Arc<LeaderLeaseState>,
        is_raft: bool,
        quiet: bool,
    ) {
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
            if let Err(e) = sm
                .scheduler
                .reconcile_with_lease(&sm, leader, leader_lease, is_raft, quiet)
                .await
            {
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

#[cfg(test)]
mod tests {
    use super::*;

    fn mk_pool(rates: &[u64], seq: u64, at: Instant) -> Pool {
        rates
            .iter()
            .enumerate()
            .map(|(i, &rate)| {
                let addr = format!("n{i}:1");
                let node = NodeRow {
                    node_id: addr.clone(),
                    addr: addr.clone(),
                    heartbeat_interval_ms: 1000,
                    state: NodeState::Alive,
                    drain_mode: None,
                    availability_zone: addr.clone(),
                    placement_group: String::new(),
                    incarnation_id: 1,
                    journal_enabled: false,
                };
                let load = LoadReport {
                    incarnation: 1,
                    sequence: seq,
                    elapsed_ms: 10_000,
                    primary: rate,
                    arena_limit: 1000,
                    ..Default::default()
                };
                let sample = Sample {
                    at,
                    load,
                    windows: 3,
                    ingest: rate,
                };
                (addr, (node, sample))
            })
            .collect()
    }

    #[test]
    fn history_enforces_takeover_join_warmup_hysteresis_and_duplicate_sequences() {
        let t0 = Instant::now();
        let mut h = History::new_for_leader(t0);

        // Window 1 at t0: still in 120s takeover cooldown.
        let p1 = mk_pool(&[90, 80, 70, 0], 1, t0);
        assert_eq!(h.eligible(&p1, 100, t0), Err(ScheduleSkipReason::Warming));

        // Duplicate sequence rejected as Stale.
        assert_eq!(
            h.eligible(&p1, 100, t0 + Duration::from_secs(10)),
            Err(ScheduleSkipReason::Stale)
        );

        // Window 2 at t0+60s: still in 120s takeover cooldown.
        let p2 = mk_pool(&[90, 80, 70, 0], 2, t0 + Duration::from_secs(60));
        assert_eq!(
            h.eligible(&p2, 100, t0 + Duration::from_secs(60)),
            Err(ScheduleSkipReason::Warming)
        );

        // Window 3 at t0+120s: takeover + join warmups satisfied and 3rd high window reached.
        let p3 = mk_pool(&[90, 80, 70, 0], 3, t0 + Duration::from_secs(120));
        assert_eq!(h.eligible(&p3, 100, t0 + Duration::from_secs(120)), Ok(()));

        // Hysteresis: mid-range skew (55% peak, 20% spread) stays eligible once high >= 3.
        let p4 = mk_pool(&[55, 50, 45, 35], 4, t0 + Duration::from_secs(130));
        assert_eq!(h.eligible(&p4, 100, t0 + Duration::from_secs(130)), Ok(()));

        // Stop threshold: spread <= 12pp resets high to 0.
        let p5 = mk_pool(&[60, 58, 55, 50], 5, t0 + Duration::from_secs(140));
        assert_eq!(
            h.eligible(&p5, 100, t0 + Duration::from_secs(140)),
            Err(ScheduleSkipReason::NoGain)
        );
    }

    #[test]
    fn history_does_not_false_pause_on_multi_node_scale_out_variance_improvement() {
        let t0 = Instant::now();
        let mut h = History::default();
        // Prime 3 high windows past 60s join warmup on a 6-node (3 -> 6) scale-out.
        for seq in 1..=3 {
            let t = t0 + Duration::from_secs(30 * seq);
            let p = mk_pool(&[90, 90, 90, 0, 0, 0], seq, t);
            let res = h.eligible(&p, 100, t);
            if seq < 3 {
                assert!(res.is_err());
            } else {
                assert_eq!(res, Ok(()));
                h.previous_variance = Some(variance_scaled(&p));
                h.record_settled(true, 1, t);
            }
        }
        // Move 1 produced [58, 90, 90, 32, 0, 0]: max-min spread is STILL 90,
        // but variance strictly dropped -> misses must stay 0!
        for i in 1..=3u64 {
            let t = t0 + Duration::from_secs(90 + 30 * i);
            let p = mk_pool(&[58, 90, 90, 32, 0, 0], 3 + i, t);
            let res = h.eligible(&p, 100, t);
            if i == 3 {
                assert_eq!(res, Ok(()));
                assert_eq!(h.misses, 0);
                h.previous_variance = Some(variance_scaled(&p));
                h.record_settled(true, 2, t);
            }
        }
        // Move 2 produced [58, 58, 90, 32, 32, 0]: max-min spread is STILL 90,
        // variance strictly dropped again -> still eligible, NOT paused!
        for i in 1..=3u64 {
            let t = t0 + Duration::from_secs(180 + 30 * i);
            let p = mk_pool(&[58, 58, 90, 32, 32, 0], 6 + i, t);
            let res = h.eligible(&p, 100, t);
            if i == 3 {
                assert_eq!(res, Ok(()));
                assert_eq!(h.misses, 0);
            }
        }
    }

    #[test]
    fn history_backs_off_exponentially_and_pauses_after_two_failures() {
        let t0 = Instant::now();
        let mut h = History::default();
        let p1 = mk_pool(&[90, 80, 70, 0], 1, t0);
        let _ = h.eligible(&p1, 100, t0);

        h.record_error(t0);
        assert_eq!(h.failures, 1);
        assert!(h.is_backing_off(t0 + Duration::from_secs(5)));
        assert!(!h.is_backing_off(t0 + Duration::from_secs(10)));

        h.record_error(t0 + Duration::from_secs(10));
        assert_eq!(h.failures, 2);
        assert!(h.is_backing_off(t0 + Duration::from_secs(29)));
        assert!(!h.is_backing_off(t0 + Duration::from_secs(30)));

        // Even after backoff & warmup elapse, failures >= 2 keeps scheduler paused.
        let p2 = mk_pool(&[90, 80, 70, 0], 2, t0 + Duration::from_secs(1000));
        assert_eq!(
            h.eligible(&p2, 100, t0 + Duration::from_secs(1000)),
            Err(ScheduleSkipReason::Paused)
        );
    }
}
