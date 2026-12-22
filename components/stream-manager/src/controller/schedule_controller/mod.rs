//! Optional load balancing, subordinate to repair and evacuation. A durable
//! intent owns one expected epoch; its recovery never depends on live traffic.
mod planner;

pub(crate) use planner::collisions;

use crate::{
    metadata::{
        NodeRow, TransitionKind,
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
use planner::{
    Candidate, Pool, Sample, utilization_extrema_ppm, validate_pool_budgets, variance_weighted_ppm2,
};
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
/// Short cap for retrying recovery of an already-claimed durable intent so a
/// fenced stream is never delayed by the 15-minute elective backoff.
const MAX_RECOVERY_BACKOFF_SECS: u64 = 30;
const STUCK_INTENT_AGE_SECS: u64 = 300;
const MAX_PLAN_CANDIDATES_PER_TICK: usize = 32;

// Utilization thresholds in PPM (`1_000_000` = 100%, `10_000` = 1 percentage point).
const START_SPREAD_PPM: u128 = 250_000;
const START_PEAK_PPM: u128 = 600_000;
const STOP_SPREAD_PPM: u128 = 120_000;
const STOP_PEAK_PPM: u128 = 500_000;

#[derive(Default)]
pub(crate) struct ScheduleController {
    pub config: ScheduleConfig,
    samples: Mutex<HashMap<String, Sample>>,
    state: Mutex<History>,
}

#[derive(Default)]
struct History {
    last_generation: Option<u64>,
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
    recovery_backoff_until: Option<Instant>,
    recovery_backoff_shift: u32,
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

        let recovery_delay_secs = 5u64
            .saturating_mul(
                1u64.checked_shl(self.recovery_backoff_shift.min(4))
                    .unwrap_or(u64::MAX),
            )
            .min(MAX_RECOVERY_BACKOFF_SECS);
        self.recovery_backoff_shift = self.recovery_backoff_shift.saturating_add(1).min(4);
        self.recovery_backoff_until = Some(now + Duration::from_secs(recovery_delay_secs));

        self.last_start = Some(now);
        self.high = 0;
    }

    fn record_settled(&mut self, matched: bool, stream_id: u32, now: Instant) {
        self.backoff_shift = 0;
        self.backoff_until = None;
        self.recovery_backoff_shift = 0;
        self.recovery_backoff_until = None;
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

    fn is_recovery_backing_off(&self, now: Instant) -> bool {
        self.recovery_backoff_until.is_some_and(|until| now < until)
    }

    fn eligible(
        &mut self,
        pool: &Pool,
        cfg: &ScheduleConfig,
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

        let (_, max_u, spread_u) = utilization_extrema_ppm(pool, cfg);

        if spread_u >= START_SPREAD_PPM && max_u >= START_PEAK_PPM {
            self.high = self.high.saturating_add(1);
        } else if self.high < 3 || spread_u <= STOP_SPREAD_PPM || max_u < STOP_PEAK_PPM {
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
            return Err(if spread_u <= STOP_SPREAD_PPM || max_u < STOP_PEAK_PPM {
                ScheduleSkipReason::NoGain
            } else {
                ScheduleSkipReason::Warming
            });
        }
        if let Some(prior_v) = self.previous_variance.take() {
            let current_v = variance_weighted_ppm2(pool, cfg);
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
            if load.resources.memory_total_bytes == 0 && total > 0 {
                load.resources.memory_total_bytes = total;
                load.resources.memory_available_bytes = available;
            }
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
        let next = match planner::placement(
            &self.config,
            pool,
            c,
            &old,
            reserve,
            ctx.stream.storage_class.uses_journal(),
        ) {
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
        // Reset observation history & restart takeover cooldown if the durable
        // leadership generation advanced (e.g., MySQL lease expired and was
        // reacquired by the same SM, or Raft term bumped).
        {
            let mut state = self.state.lock();
            if state.last_generation.is_some_and(|prev| prev != generation) {
                self.samples.lock().clear();
                *state = History::new_for_leader(now);
            }
            state.last_generation = Some(generation);
        }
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
            // Recovery of an already-claimed intent uses its own short bounded
            // backoff (<= 30s) and is never blocked by the 15-min elective backoff.
            if self.state.lock().is_recovery_backing_off(now) {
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
                if let Some(ctx) = sm.store.get_seal_context(sid, epoch).await?
                    && (!ctx.is_epoch_ready || !ctx.has_active_extent)
                {
                    metrics.record_schedule_skip(ScheduleSkipReason::Recovery);
                    return Ok(());
                }
                if !still_leader() {
                    return Ok(());
                }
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
        if let Err(reason) = validate_pool_budgets(&pool, &self.config) {
            self.state.lock().high = 0;
            metrics.record_schedule_skip(reason);
            return Ok(());
        }

        let (_, _, spread_u_ppm) = utilization_extrema_ppm(&pool, &self.config);
        let spread_bps = (spread_u_ppm / 100).min(u128::from(u64::MAX)) as u64;
        metrics
            .schedule_spread_bps
            .store(spread_bps, Ordering::Relaxed);

        {
            let mut state = self.state.lock();
            if let Err(reason) = state.eligible(&pool, &self.config, now) {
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
                state.previous_variance = Some(variance_weighted_ppm2(&pool, &self.config));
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
        let expected_actor = format!("schedule:{}", fence.intent.attempt_id);
        let events = sm
            .store
            .get_transition_events(sid, epoch, TransitionKind::Advance, 256)
            .await?;
        let committed_by_attempt = events
            .iter()
            .any(|ev| ev.actor.as_deref() == Some(expected_actor.as_str()));
        let exact_epoch = epoch.0 == fence.intent.epoch + 1;
        let membership_matched = replicas.len() == fence.intent.desired.len()
            && replicas.iter().zip(&fence.intent.desired).all(|(r, m)| {
                r.node_addr == m.addr && alive_by_addr.get(&r.node_addr) == Some(&m.incarnation)
            });
        let matched = exact_epoch && committed_by_attempt && membership_matched;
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
            } else if !exact_epoch || !committed_by_attempt {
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
    use common::schedule::NodeResources;

    fn default_cfg() -> ScheduleConfig {
        ScheduleConfig {
            ingest_bytes_per_sec: 100,
            outbound_bytes_per_sec: 100,
            ..Default::default()
        }
    }

    fn mk_pool_with_caps(entries: &[(u64, u64)], seq: u64, at: Instant) -> Pool {
        entries
            .iter()
            .enumerate()
            .map(|(i, &(rate, cap))| {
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
                    resources: NodeResources {
                        nic_bandwidth_bytes_per_sec: cap,
                        ..Default::default()
                    },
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

    fn mk_pool(rates: &[u64], seq: u64, at: Instant) -> Pool {
        let entries: Vec<_> = rates.iter().map(|&r| (r, 0)).collect();
        mk_pool_with_caps(&entries, seq, at)
    }

    #[test]
    fn history_enforces_takeover_join_warmup_hysteresis_and_duplicate_sequences() {
        let cfg = default_cfg();
        let t0 = Instant::now();
        let mut h = History::new_for_leader(t0);

        let p1 = mk_pool(&[90, 80, 70, 0], 1, t0);
        assert_eq!(h.eligible(&p1, &cfg, t0), Err(ScheduleSkipReason::Warming));

        assert_eq!(
            h.eligible(&p1, &cfg, t0 + Duration::from_secs(10)),
            Err(ScheduleSkipReason::Stale)
        );

        let p2 = mk_pool(&[90, 80, 70, 0], 2, t0 + Duration::from_secs(60));
        assert_eq!(
            h.eligible(&p2, &cfg, t0 + Duration::from_secs(60)),
            Err(ScheduleSkipReason::Warming)
        );

        let p3 = mk_pool(&[90, 80, 70, 0], 3, t0 + Duration::from_secs(120));
        assert_eq!(h.eligible(&p3, &cfg, t0 + Duration::from_secs(120)), Ok(()));

        let p4 = mk_pool(&[55, 50, 45, 35], 4, t0 + Duration::from_secs(130));
        assert_eq!(h.eligible(&p4, &cfg, t0 + Duration::from_secs(130)), Ok(()));

        let p5 = mk_pool(&[60, 58, 55, 50], 5, t0 + Duration::from_secs(140));
        assert_eq!(
            h.eligible(&p5, &cfg, t0 + Duration::from_secs(140)),
            Err(ScheduleSkipReason::NoGain)
        );
    }

    #[test]
    fn history_evaluates_heterogeneous_spot_instance_utilization_and_variance() {
        let cfg = ScheduleConfig::default();
        let t0 = Instant::now();
        let mut h = History::default();
        // Mixed spot cluster: 400 MiB/s node at 300 (75%), 200 MiB/s node at 140 (70%),
        // 100 MiB/s node at 0 (0%).
        for seq in 1..=3 {
            let t = t0 + Duration::from_secs(30 * seq);
            let p = mk_pool_with_caps(&[(300, 400), (140, 200), (0, 100)], seq, t);
            let res = h.eligible(&p, &cfg, t);
            if seq < 3 {
                assert!(res.is_err());
            } else {
                assert_eq!(res, Ok(()));
                h.previous_variance = Some(variance_weighted_ppm2(&p, &cfg));
                h.record_settled(true, 1, t);
            }
        }
        // After moving 60 MiB/s from 400 MiB/s node to 100 MiB/s node:
        // utilizations become (60%, 70%, 60%) -> spread = 10pp <= 12pp -> balanced!
        let p_balanced = mk_pool_with_caps(
            &[(240, 400), (140, 200), (60, 100)],
            4,
            t0 + Duration::from_secs(180),
        );
        assert!(variance_weighted_ppm2(&p_balanced, &cfg) < h.previous_variance.unwrap());
        assert_eq!(
            h.eligible(&p_balanced, &cfg, t0 + Duration::from_secs(180)),
            Err(ScheduleSkipReason::NoGain)
        );
    }

    #[test]
    fn history_does_not_false_pause_on_multi_node_scale_out_variance_improvement() {
        let cfg = default_cfg();
        let t0 = Instant::now();
        let mut h = History::default();
        for seq in 1..=3 {
            let t = t0 + Duration::from_secs(30 * seq);
            let p = mk_pool(&[90, 90, 90, 0, 0, 0], seq, t);
            let res = h.eligible(&p, &cfg, t);
            if seq < 3 {
                assert!(res.is_err());
            } else {
                assert_eq!(res, Ok(()));
                h.previous_variance = Some(variance_weighted_ppm2(&p, &cfg));
                h.record_settled(true, 1, t);
            }
        }
        for i in 1..=3u64 {
            let t = t0 + Duration::from_secs(90 + 30 * i);
            let p = mk_pool(&[58, 90, 90, 32, 0, 0], 3 + i, t);
            let res = h.eligible(&p, &cfg, t);
            if i == 3 {
                assert_eq!(res, Ok(()));
                assert_eq!(h.misses, 0);
                h.previous_variance = Some(variance_weighted_ppm2(&p, &cfg));
                h.record_settled(true, 2, t);
            }
        }
        for i in 1..=3u64 {
            let t = t0 + Duration::from_secs(180 + 30 * i);
            let p = mk_pool(&[58, 58, 90, 32, 32, 0], 6 + i, t);
            let res = h.eligible(&p, &cfg, t);
            if i == 3 {
                assert_eq!(res, Ok(()));
                assert_eq!(h.misses, 0);
            }
        }
    }

    #[test]
    fn history_backs_off_exponentially_and_pauses_after_two_failures() {
        let cfg = default_cfg();
        let t0 = Instant::now();
        let mut h = History::default();
        let p1 = mk_pool(&[90, 80, 70, 0], 1, t0);
        let _ = h.eligible(&p1, &cfg, t0);

        h.record_error(t0);
        assert_eq!(h.failures, 1);
        assert!(h.is_backing_off(t0 + Duration::from_secs(5)));
        assert!(!h.is_backing_off(t0 + Duration::from_secs(10)));

        h.record_error(t0 + Duration::from_secs(10));
        assert_eq!(h.failures, 2);
        assert!(h.is_backing_off(t0 + Duration::from_secs(29)));
        assert!(!h.is_backing_off(t0 + Duration::from_secs(30)));

        // Recovery backoff stays short (<= 30s) even after repeated errors push
        // elective backoff toward 15 minutes.
        for i in 0..6u64 {
            h.record_error(t0 + Duration::from_secs(100 + i));
        }
        assert!(h.is_backing_off(t0 + Duration::from_secs(500)));
        assert!(!h.is_recovery_backing_off(t0 + Duration::from_secs(140)));

        let p2 = mk_pool(&[90, 80, 70, 0], 2, t0 + Duration::from_secs(1000));
        assert_eq!(
            h.eligible(&p2, &cfg, t0 + Duration::from_secs(1000)),
            Err(ScheduleSkipReason::Paused)
        );
    }
}
