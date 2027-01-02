//! Leader-only automatic Partition Server failover controller, ephemeral liveness
//! tracker, and telemetry.
//!
//! Safety contract:
//! - Heartbeat loss NEVER grants ownership; it only initiates route withdrawal
//!   (`Change::BeginFailover`) and, after waiting out the full serving grant plus
//!   clock margin (`grant_expiry_wait_ms`), authorizes pre-open two-store fencing
//!   (`Change::GrantFencing`).
//! - Ephemeral heartbeats are scoped to the active PM leader term and are NEVER
//!   written to the durable PM catalog receipt journal.

use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;
use std::sync::Mutex;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{Duration, Instant};

use common::config::{FailoverConfig, PartitionTableConfig};
use partition_api::PartitionId;
use partition_api::control::{Change, Command, Pending, PsHeartbeat, PsRangeState, TransferKind};
use tokio::sync::watch;
use uuid::Uuid;

use self::placement::Placement;
pub(crate) use self::placement::Target;
use crate::{Catalog, Local, layout};

mod enrollment;
mod placement;

const STORAGE_CLASS_MEMORY: u8 = 0;

/// Snapshot of automatic PS failover controller counters and active blocked reasons.
#[derive(Debug, Clone, Default, PartialEq, Eq, serde::Serialize)]
pub struct FailoverMetricsSnapshot {
    pub recovery_attempts_total: u64,
    pub fencing_grants_total: u64,
    pub retargets_total: u64,
    pub recoveries_completed_total: u64,
    pub blocked_no_spare_total: u64,
    pub blocked_legacy_total: u64,
    pub blocked_storage_incompatible_total: u64,
    pub last_recovery_duration_ms: u64,
    pub active_recoveries: u64,
    pub layout_error: Option<String>,
    pub blocked_partitions: BTreeMap<u64, String>,
}

/// Lock-free counters + bounded blocked-reason map for the failover controller.
#[derive(Default)]
pub struct FailoverMetrics {
    recovery_attempts_total: AtomicU64,
    fencing_grants_total: AtomicU64,
    retargets_total: AtomicU64,
    recoveries_completed_total: AtomicU64,
    blocked_no_spare_total: AtomicU64,
    blocked_legacy_total: AtomicU64,
    blocked_storage_incompatible_total: AtomicU64,
    last_recovery_duration_ms: AtomicU64,
    active_recoveries: AtomicU64,
    layout_error: Mutex<Option<String>>,
    blocked_partitions: Mutex<BTreeMap<u64, String>>,
}

impl FailoverMetrics {
    pub fn snapshot(&self) -> FailoverMetricsSnapshot {
        FailoverMetricsSnapshot {
            recovery_attempts_total: self.recovery_attempts_total.load(Ordering::Relaxed),
            fencing_grants_total: self.fencing_grants_total.load(Ordering::Relaxed),
            retargets_total: self.retargets_total.load(Ordering::Relaxed),
            recoveries_completed_total: self.recoveries_completed_total.load(Ordering::Relaxed),
            blocked_no_spare_total: self.blocked_no_spare_total.load(Ordering::Relaxed),
            blocked_legacy_total: self.blocked_legacy_total.load(Ordering::Relaxed),
            blocked_storage_incompatible_total: self
                .blocked_storage_incompatible_total
                .load(Ordering::Relaxed),
            last_recovery_duration_ms: self.last_recovery_duration_ms.load(Ordering::Relaxed),
            active_recoveries: self.active_recoveries.load(Ordering::Relaxed),
            layout_error: self.layout_error.lock().unwrap().clone(),
            blocked_partitions: self.blocked_partitions.lock().unwrap().clone(),
        }
    }

    fn set_layout_error(&self, error: Option<String>) {
        let mut current = self.layout_error.lock().unwrap();
        if *current != error {
            if let Some(reason) = &error {
                eprintln!("PM reconciliation blocked: {reason}");
            }
            *current = error;
        }
    }

    fn set_blocked(&self, pid: u64, reason: impl Into<String>) {
        self.blocked_partitions
            .lock()
            .unwrap()
            .insert(pid, reason.into());
    }

    fn clear_blocked(&self, pid: u64) {
        self.blocked_partitions.lock().unwrap().remove(&pid);
    }
}

#[derive(Clone, Debug)]
struct ObservedServer {
    report: PsHeartbeat,
    last_seen: Instant,
    /// Set if two conflicting active sessions presented the same `(server_id, incarnation)`
    /// within the current heartbeat window; excluded as a failover target until resolved.
    ambiguous_session: bool,
}

impl ObservedServer {
    fn load_error(&self, pending: &Pending, state: PsRangeState) -> Option<&str> {
        let assignment = &pending.assignment;
        self.report.ranges.iter().find_map(|range| {
            (range.partition_id == assignment.range.id.0
                && range.epoch == assignment.epoch
                && range.operation == Some(pending.operation)
                && range.state == state)
                .then_some(range.error.as_str())
        })
    }
}

struct RejectedTarget {
    epoch: u64,
    incarnation: Uuid,
    session: Uuid,
}

#[derive(Clone, Debug)]
struct SourceHints {
    failure_domain: String,
    storage_class: u8,
    replication_factor: u8,
}

struct LivenessState {
    term: u64,
    term_started_at: Instant,
    servers: BTreeMap<u64, ObservedServer>,
    unseen: BTreeMap<u64, Instant>,
    /// Last known storage/topology profile per server_id (retained across crash for compatibility).
    source_hints: BTreeMap<u64, SourceHints>,
    /// Monotonic timestamp when the current leader first observed a withdrawn un-excluded transfer.
    withdrawal_observed: BTreeMap<(u64, Uuid), Instant>,
    /// (Partition, server) rejections survive retargets within the same unclaimed epoch.
    rejected: BTreeMap<(u64, u64), RejectedTarget>,
    /// Per-partition backoff deadline after a blocked or failed attempt.
    retry_after: BTreeMap<u64, Instant>,
    /// Monotonic start time of in-progress failover attempts for duration telemetry.
    attempt_started: BTreeMap<u64, Instant>,
}

impl Default for LivenessState {
    fn default() -> Self {
        Self {
            term: 0,
            term_started_at: Instant::now(),
            servers: BTreeMap::new(),
            unseen: BTreeMap::new(),
            source_hints: BTreeMap::new(),
            withdrawal_observed: BTreeMap::new(),
            rejected: BTreeMap::new(),
            retry_after: BTreeMap::new(),
            attempt_started: BTreeMap::new(),
        }
    }
}

/// Ephemeral, leader-term-scoped PS liveness and capacity tracker.
pub struct LivenessTracker {
    state: Mutex<LivenessState>,
}

impl Default for LivenessTracker {
    fn default() -> Self {
        Self {
            state: Mutex::new(LivenessState::default()),
        }
    }
}

impl LivenessTracker {
    pub fn record_heartbeat(&self, term: u64, report: PsHeartbeat, now: Instant) {
        if term == 0
            || report.server_id == 0
            || report.incarnation.is_nil()
            || report.session.is_nil()
        {
            return;
        }
        let mut s = self.state.lock().unwrap();
        if s.term != term {
            s.reset_for_term(term, now);
        }
        s.source_hints.insert(
            report.server_id,
            SourceHints {
                failure_domain: report.failure_domain.clone(),
                storage_class: report.storage_class,
                replication_factor: report.replication_factor,
            },
        );
        let ambiguous_session = s.servers.get(&report.server_id).is_some_and(|prev| {
            prev.report.incarnation == report.incarnation
                && prev.report.session != report.session
                && now.saturating_duration_since(prev.last_seen) < Duration::from_secs(2)
        });
        s.servers.insert(
            report.server_id,
            ObservedServer {
                report,
                last_seen: now,
                ambiguous_session,
            },
        );
    }

    pub fn sync_term(&self, term: u64, now: Instant) {
        let mut s = self.state.lock().unwrap();
        if s.term != term {
            s.reset_for_term(term, now);
        }
    }
}

impl LivenessState {
    fn reset_for_term(&mut self, term: u64, now: Instant) {
        self.term = term;
        self.term_started_at = now;
        self.servers.clear();
        self.unseen.clear();
        self.withdrawal_observed.clear();
        self.rejected.clear();
        self.retry_after.clear();
        self.attempt_started.clear();
    }

    fn owner_is_dead(
        &self,
        server_id: u64,
        expected_incarnation: Uuid,
        expected_session: Uuid,
        now: Instant,
        timeout: Duration,
    ) -> bool {
        if let Some(obs) = self.servers.get(&server_id) {
            if obs.report.incarnation != expected_incarnation
                || obs.report.session != expected_session
            {
                // A fresh process or new incarnation replaced the prior session; never mask loss.
                return true;
            }
            return now.saturating_duration_since(obs.last_seen) >= timeout;
        }
        // Unseen owner: allow a full grace period after leadership start before declaring dead.
        now.saturating_duration_since(self.term_started_at) >= timeout
    }

    fn should_retarget_unclaimed(
        &mut self,
        catalog: &Catalog,
        pending: &Pending,
        now: Instant,
        timeout: Duration,
    ) -> bool {
        let target = &pending.assignment;
        if !catalog.map.servers.contains_key(&target.server_id) {
            return true;
        }
        let Some(obs) = self.servers.get(&target.server_id) else {
            return now.saturating_duration_since(self.term_started_at) >= timeout;
        };
        let report = &obs.report;
        if report.incarnation != target.incarnation
            || report.draining
            || !report.ready
            || now.saturating_duration_since(obs.last_seen) >= timeout
        {
            return true;
        }
        // There is no claimed session to compare. Only accept an unambiguous
        // heartbeat from the registered target for this exact load attempt.
        if obs.ambiguous_session
            || !catalog
                .map
                .servers
                .get(&target.server_id)
                .is_some_and(|reg| {
                    reg.incarnation == report.incarnation && reg.endpoint == report.endpoint
                })
        {
            return false;
        }
        if catalog
            .map
            .profiles
            .get(&target.range.table.0)
            .is_some_and(|p| !obs.supports(p))
        {
            return true;
        }
        if obs.load_error(pending, PsRangeState::Failed).is_none() {
            return false;
        }
        let rejection = RejectedTarget {
            epoch: target.epoch,
            incarnation: report.incarnation,
            session: report.session,
        };
        self.rejected
            .insert((target.range.id.0, target.server_id), rejection);
        true
    }
}

/// Evaluate one leader reconciliation step against an authoritative `(term, catalog)` view.
/// Pure planning helper (easy to test deterministically) returning at most one guarded `Change`.
pub(crate) fn plan_reconcile_step(
    term: u64,
    catalog: &Catalog,
    liveness: &LivenessTracker,
    metrics: &FailoverMetrics,
    config: &FailoverConfig,
    now: Instant,
) -> Option<Change> {
    let hb_timeout = Duration::from_millis(config.heartbeat_timeout_ms.max(100));
    let grant_wait = Duration::from_millis(config.grant_expiry_wait_ms);
    let backoff = Duration::from_millis(config.retry_backoff_ms);

    let mut s = liveness.state.lock().unwrap();
    if s.term != term {
        s.reset_for_term(term, now);
    }

    s.servers
        .retain(|id, _| catalog.map.servers.contains_key(id));
    s.source_hints
        .retain(|id, _| catalog.map.servers.contains_key(id));
    let placement = Placement::new(catalog, now, hb_timeout);

    // A live claimant can prove the generation needs operator intervention. Do not
    // rotate the same corrupt store through healthy hosts or occupy recovery slots.
    let mut blocked = BTreeSet::new();
    for (&pid, pending) in &catalog.pending {
        let Some(session) = pending.session else {
            continue;
        };
        let a = &pending.assignment;
        if s.owner_is_dead(a.server_id, a.incarnation, session, now, hb_timeout) {
            continue;
        }
        if let Some(obs) = s.servers.get(&a.server_id) {
            if let Some(reason) = obs.load_error(pending, PsRangeState::Blocked) {
                metrics.set_blocked(pid, format!("provisioning blocked: {reason}"));
                blocked.insert(pid);
            } else if obs.load_error(pending, PsRangeState::Failed).is_none() {
                metrics.clear_blocked(pid);
            }
        }
    }

    // Track completed recoveries for duration metrics and prune stale withdrawal timers.
    let unfinished_transfers: BTreeSet<u64> = catalog
        .transfers
        .iter()
        .filter(|(pid, t)| t.recovery.is_none() && !blocked.contains(*pid))
        .map(|(&pid, _)| pid)
        .collect();
    metrics
        .active_recoveries
        .store(unfinished_transfers.len() as u64, Ordering::Relaxed);
    s.withdrawal_observed.retain(|(pid, op), _| {
        catalog
            .transfers
            .get(pid)
            .is_some_and(|t| t.operation == *op && t.exclusion.is_none())
    });
    // RetargetPending rotates the operation and writer token, but not the epoch.
    // Forget old rejections once a target claims or the transfer moves on.
    s.rejected.retain(|&(pid, _), rejection| {
        catalog
            .pending
            .get(&pid)
            .is_some_and(|p| p.session.is_none() && p.assignment.epoch == rejection.epoch)
    });
    let completed: Vec<u64> = s
        .attempt_started
        .keys()
        .copied()
        .filter(|pid| catalog.map.routes.contains_key(pid) && !unfinished_transfers.contains(pid))
        .collect();
    for pid in completed {
        if let Some(started) = s.attempt_started.remove(&pid) {
            metrics
                .recoveries_completed_total
                .fetch_add(1, Ordering::Relaxed);
            metrics.last_recovery_duration_ms.store(
                now.saturating_duration_since(started).as_millis() as u64,
                Ordering::Relaxed,
            );
            metrics.clear_blocked(pid);
            s.retry_after.remove(&pid);
        }
    }

    // Phase A: Reconcile durable in-flight transfers BEFORE starting new failovers.
    for (&pid, transfer) in &catalog.transfers {
        if transfer.recovery.is_some() {
            continue;
        }
        let Some(spec) = catalog.find_spec(PartitionId(pid)) else {
            continue;
        };
        if !spec.managed_failover {
            continue;
        }

        // Case A1: Route already withdrawn without exclusion.
        if transfer.exclusion.is_none() {
            let source_dead = transfer.kind == TransferKind::Failover
                || s.owner_is_dead(
                    transfer.source.server_id,
                    transfer.source.incarnation,
                    transfer.source_session,
                    now,
                    hb_timeout,
                );
            if !source_dead {
                continue;
            }
            let observed_at = *s
                .withdrawal_observed
                .entry((pid, transfer.operation))
                .or_insert(now);
            if now.saturating_duration_since(observed_at) >= grant_wait {
                metrics.clear_blocked(pid);
                return Some(Change::GrantFencing {
                    partition: PartitionId(pid),
                    operation: transfer.operation,
                    source_epoch: transfer.source.epoch,
                });
            }
            continue;
        }
    }

    // A fresh creator has no transfer. After Claim it must be fenced like any other writer.
    let max_conc = config.max_concurrent_recoveries.max(1);
    for (&pid, pending) in &catalog.pending {
        let Some(spec) = catalog.find_spec(PartitionId(pid)) else {
            continue;
        };
        let transfer = catalog.transfers.get(&pid);
        if blocked.contains(&pid)
            || !spec.managed_failover
            || (pending.session.is_none()
                && transfer.is_none()
                && !catalog.map.profiles.contains_key(&spec.range.table.0))
        {
            continue;
        }
        if !unfinished_transfers.contains(&pid)
            && pending.session.is_some()
            && unfinished_transfers.len() >= max_conc
        {
            continue;
        }
        if s.retry_after.get(&pid).is_some_and(|&until| now < until) {
            continue;
        }
        match pending.session {
            None => {
                if s.should_retarget_unclaimed(catalog, pending, now, hb_timeout) {
                    if let Some((new_target, new_inc)) = placement.select(
                        &s,
                        spec,
                        transfer.map(|t| &t.source),
                        Some(pending.assignment.server_id),
                    ) {
                        metrics.clear_blocked(pid);
                        return Some(Change::RetargetPending {
                            partition: PartitionId(pid),
                            operation: pending.operation,
                            expected_target: pending.assignment.server_id,
                            new_target,
                            new_incarnation: new_inc,
                        });
                    }
                    metrics
                        .blocked_no_spare_total
                        .fetch_add(1, Ordering::Relaxed);
                    metrics.set_blocked(pid, "retarget blocked: no eligible spare PS");
                    s.retry_after.insert(pid, now + backoff);
                }
            }
            Some(loader_session) => {
                // Claimed provisional loader died or explicitly reported load failure ->
                // treat as a potential writer and fence with a strictly higher writer_token.
                let failed = s
                    .servers
                    .get(&pending.assignment.server_id)
                    .filter(|obs| {
                        obs.report.incarnation == pending.assignment.incarnation
                            && obs.report.session == loader_session
                    })
                    .and_then(|obs| obs.load_error(pending, PsRangeState::Failed));
                let dead = !catalog
                    .map
                    .servers
                    .contains_key(&pending.assignment.server_id)
                    || failed.is_some()
                    || s.owner_is_dead(
                        pending.assignment.server_id,
                        pending.assignment.incarnation,
                        loader_session,
                        now,
                        hb_timeout,
                    );
                if dead {
                    if let Some((target, inc)) = placement.select(
                        &s,
                        spec,
                        Some(&pending.assignment),
                        Some(pending.assignment.server_id),
                    ) {
                        metrics.clear_blocked(pid);
                        s.attempt_started.entry(pid).or_insert(now);
                        return Some(Change::BeginFailover {
                            partition: PartitionId(pid),
                            expected_epoch: pending.assignment.epoch,
                            target,
                            incarnation: inc,
                        });
                    }
                    let reason = match failed {
                        Some(err) => {
                            format!("claimed loader failed ({err}); no eligible spare PS")
                        }
                        None => "claimed loader unresponsive; no eligible spare PS".to_string(),
                    };
                    metrics
                        .blocked_no_spare_total
                        .fetch_add(1, Ordering::Relaxed);
                    metrics.set_blocked(pid, reason);
                    s.retry_after.insert(pid, now + backoff);
                }
            }
        }
    }

    // Phase B: Initiate automatic failover for serving routes whose owner lost liveness.
    for (&pid, route) in &catalog.map.routes {
        if unfinished_transfers.len() >= max_conc {
            break;
        }
        if catalog.pending.contains_key(&pid) || unfinished_transfers.contains(&pid) {
            continue;
        }
        if s.retry_after.get(&pid).is_some_and(|&until| now < until) {
            continue;
        }
        let Some(&owner_session) = catalog.sessions.get(&pid) else {
            continue;
        };
        if !s.owner_is_dead(
            route.server_id,
            route.incarnation,
            owner_session,
            now,
            hb_timeout,
        ) {
            metrics.clear_blocked(pid);
            continue;
        }
        let Some(spec) = catalog.find_spec(PartitionId(pid)) else {
            continue;
        };
        if !spec.managed_failover {
            metrics.blocked_legacy_total.fetch_add(1, Ordering::Relaxed);
            metrics.set_blocked(pid, "legacy generation (managed_failover=false)");
            s.retry_after.insert(pid, now + backoff);
            continue;
        }
        if s.source_hints
            .get(&route.server_id)
            .is_some_and(|h| h.storage_class == STORAGE_CLASS_MEMORY)
        {
            metrics
                .blocked_storage_incompatible_total
                .fetch_add(1, Ordering::Relaxed);
            metrics.set_blocked(pid, "StorageClass::Memory excluded from automatic failover");
            s.retry_after.insert(pid, now + backoff);
            continue;
        }
        if let Some((target, inc)) = placement.select(&s, spec, Some(route), Some(route.server_id))
        {
            metrics.clear_blocked(pid);
            s.attempt_started.entry(pid).or_insert(now);
            return Some(Change::BeginFailover {
                partition: PartitionId(pid),
                expected_epoch: route.epoch,
                target,
                incarnation: inc,
            });
        }
        metrics
            .blocked_no_spare_total
            .fetch_add(1, Ordering::Relaxed);
        metrics.set_blocked(pid, "no eligible spare PS available");
        s.retry_after.insert(pid, now + backoff);
    }

    // Only configured tables opt in to automatic first placement.
    for table in catalog.map.profiles.keys() {
        for spec in &catalog.map.tables[table] {
            let pid = spec.range.id.0;
            if catalog.map.routes.contains_key(&pid)
                || catalog.pending.contains_key(&pid)
                || catalog.transfers.contains_key(&pid)
                || s.retry_after.get(&pid).is_some_and(|&until| now < until)
            {
                continue;
            }
            if let Some((server_id, incarnation)) = placement.select(&s, spec, None, None) {
                metrics.clear_blocked(pid);
                return Some(Change::Assign {
                    partition: spec.range.id,
                    expected_epoch: 0,
                    server_id,
                    incarnation,
                });
            }
            metrics
                .blocked_no_spare_total
                .fetch_add(1, Ordering::Relaxed);
            metrics.set_blocked(
                pid,
                "initial placement blocked: no eligible PS with matching WAL profile and capacity",
            );
            s.retry_after.insert(pid, now + backoff);
        }
    }
    None
}

/// Spawn the cancellable leader-only failover reconciler loop.
pub(crate) fn spawn_reconciler(
    local: Arc<Local>,
    liveness: Arc<LivenessTracker>,
    metrics: Arc<FailoverMetrics>,
    config: FailoverConfig,
    tables: Vec<PartitionTableConfig>,
    mut stop: watch::Receiver<bool>,
) -> tokio::task::JoinHandle<()> {
    tokio::spawn(async move {
        let interval = Duration::from_millis(config.reconcile_interval_ms.max(50));
        let mut tick = tokio::time::interval(interval);
        tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
        loop {
            tokio::select! {
                _ = stop.changed() => break,
                _ = tick.tick() => {}
            }
            if *stop.borrow() {
                break;
            }
            // Authoritative local leader check ONLY (MySQL candidate+lease or Raft ReadIndex).
            let Ok(view) = local.view().await else {
                continue;
            };
            let now = Instant::now();
            liveness.observe_registrations(view.term, &view.catalog.map, now);
            let bootstrap = match layout::reconcile(&tables, &view.catalog.map) {
                Ok(change) => change,
                Err(error) => {
                    metrics.set_layout_error(Some(error.to_string()));
                    continue;
                }
            };
            if bootstrap.is_none() {
                metrics.set_layout_error(None);
            }
            // Even a candidate with empty tables and disabled failover must report drift.
            if !config.enabled {
                continue;
            }
            let Some(change) = bootstrap.or_else(|| {
                plan_reconcile_step(view.term, &view.catalog, &liveness, &metrics, &config, now)
            }) else {
                continue;
            };
            let cmd = Command {
                term: view.term,
                request: Uuid::new_v4(),
                expected_revision: view.catalog.map.revision,
                change: change.clone(),
            };
            match local.commit(cmd).await {
                Ok(Ok(_)) => match change {
                    Change::BeginFailover { .. } => {
                        metrics
                            .recovery_attempts_total
                            .fetch_add(1, Ordering::Relaxed);
                    }
                    Change::GrantFencing { .. } => {
                        metrics.fencing_grants_total.fetch_add(1, Ordering::Relaxed);
                    }
                    Change::RetargetPending { .. } => {
                        metrics.retargets_total.fetch_add(1, Ordering::Relaxed);
                    }
                    _ => {}
                },
                Ok(Err(crate::Rejection::Capacity))
                    if matches!(change, Change::BootstrapManaged { .. }) =>
                {
                    metrics.set_layout_error(Some(
                        "configured layout exceeds PM command or catalog capacity".into(),
                    ));
                }
                Ok(Err(_)) | Err(_) => {
                    // Ambiguous or stale term/revision: re-read authoritative state next tick.
                }
            }
        }
    })
}

#[cfg(test)]
mod tests;
