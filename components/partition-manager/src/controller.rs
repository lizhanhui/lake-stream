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

use common::config::FailoverConfig;
use partition_api::PartitionId;
use partition_api::control::{
    Change, Command, PartitionSpec, PsHeartbeat, PsRangeState, TransferKind,
};
use tokio::sync::watch;
use uuid::Uuid;

use crate::{Catalog, Local};

const STORAGE_CLASS_MEMORY: u8 = 0;

/// Snapshot of automatic PS failover controller counters and active blocked reasons.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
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
            blocked_partitions: self.blocked_partitions.lock().unwrap().clone(),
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
    /// Last known storage/topology profile per server_id (retained across crash for compatibility).
    source_hints: BTreeMap<u64, SourceHints>,
    /// Monotonic timestamp when the current leader first observed a withdrawn un-excluded transfer.
    withdrawal_observed: BTreeMap<(u64, Uuid), Instant>,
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
            source_hints: BTreeMap::new(),
            withdrawal_observed: BTreeMap::new(),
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
        self.withdrawal_observed.clear();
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

    fn target_unclaimed_is_dead(
        &self,
        server_id: u64,
        expected_incarnation: Uuid,
        now: Instant,
        timeout: Duration,
    ) -> bool {
        if let Some(obs) = self.servers.get(&server_id) {
            if obs.report.incarnation != expected_incarnation
                || obs.report.draining
                || !obs.report.ready
            {
                return true;
            }
            return now.saturating_duration_since(obs.last_seen) >= timeout;
        }
        now.saturating_duration_since(self.term_started_at) >= timeout
    }

    fn loader_reported_failure(
        &self,
        server_id: u64,
        expected_incarnation: Uuid,
        expected_session: Uuid,
        pid: u64,
        epoch: u64,
        operation: Uuid,
    ) -> Option<String> {
        let obs = self.servers.get(&server_id)?;
        if obs.report.incarnation != expected_incarnation || obs.report.session != expected_session
        {
            return None;
        }
        obs.report.ranges.iter().find_map(|r| {
            (r.partition_id == pid
                && r.epoch == epoch
                && r.operation == Some(operation)
                && r.state == PsRangeState::Failed)
                .then(|| r.error.clone())
        })
    }

    fn select_target(
        &self,
        catalog: &Catalog,
        source_server_id: u64,
        exclude_server_id: u64,
        exclude_incarnation: Uuid,
        now: Instant,
        timeout: Duration,
    ) -> Option<(u64, Uuid)> {
        let source_hints = self.source_hints.get(&source_server_id);
        let source_domain = source_hints
            .map(|h| h.failure_domain.as_str())
            .unwrap_or("");
        let mut pending_counts: BTreeMap<u64, u32> = BTreeMap::new();
        for p in catalog.pending.values() {
            *pending_counts.entry(p.assignment.server_id).or_default() += 1;
        }
        for t in catalog.transfers.values() {
            if t.recovery.is_none() && !catalog.pending.contains_key(&t.target.range.id.0) {
                *pending_counts.entry(t.target.server_id).or_default() += 1;
            }
        }

        let mut best: Option<((bool, u32, u64), u64, Uuid)> = None;
        for (&sid, obs) in &self.servers {
            if sid == exclude_server_id
                || obs.report.incarnation == exclude_incarnation
                || obs.ambiguous_session
                || now.saturating_duration_since(obs.last_seen) >= timeout
                || !obs.report.ready
                || obs.report.draining
                || !obs.report.supports_managed_failover
                || obs.report.storage_class == STORAGE_CLASS_MEMORY
                || obs.report.replication_factor == 0
            {
                continue;
            }
            let Some(reg) = catalog.map.servers.get(&sid) else {
                continue;
            };
            if reg.incarnation != obs.report.incarnation || reg.endpoint != obs.report.endpoint {
                continue;
            }
            if let Some(hints) = source_hints {
                if hints.storage_class == STORAGE_CLASS_MEMORY {
                    continue;
                }
                if hints.storage_class != 0 && obs.report.storage_class != hints.storage_class {
                    continue;
                }
                if hints.replication_factor != 0
                    && obs.report.replication_factor != hints.replication_factor
                {
                    continue;
                }
            }
            let pending = pending_counts.get(&sid).copied().unwrap_or(0);
            let used = obs.report.hosted_ranges.saturating_add(pending);
            let cap = if obs.report.capacity_ranges == 0 {
                64
            } else {
                obs.report.capacity_ranges
            };
            if used >= cap {
                continue;
            }
            let same_domain = !source_domain.is_empty()
                && !obs.report.failure_domain.is_empty()
                && source_domain == obs.report.failure_domain;
            let score = (same_domain, used, sid);
            if best.as_ref().is_none_or(|b| score < b.0) {
                best = Some((score, sid, obs.report.incarnation));
            }
        }
        best.map(|(_, sid, inc)| (sid, inc))
    }
}

fn find_spec(catalog: &Catalog, pid: u64) -> Option<&PartitionSpec> {
    catalog
        .map
        .tables
        .values()
        .flatten()
        .find(|s| s.range.id.0 == pid)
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

    // Track completed recoveries for duration metrics and prune stale withdrawal timers.
    let unfinished_transfers: BTreeSet<u64> = catalog
        .transfers
        .iter()
        .filter(|(_, t)| t.recovery.is_none())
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
        let Some(spec) = find_spec(catalog, pid) else {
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

        // Case A2: Exclusion recorded and a provisional Pending assignment exists.
        if let Some(pending) = catalog.pending.get(&pid) {
            if s.retry_after.get(&pid).is_some_and(|&until| now < until) {
                continue;
            }
            match pending.session {
                None => {
                    // Unclaimed target died before claiming -> conditional RetargetPending.
                    if s.target_unclaimed_is_dead(
                        pending.assignment.server_id,
                        pending.assignment.incarnation,
                        now,
                        hb_timeout,
                    ) {
                        if let Some((new_target, new_inc)) = s.select_target(
                            catalog,
                            transfer.source.server_id,
                            pending.assignment.server_id,
                            transfer.source.incarnation,
                            now,
                            hb_timeout,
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
                    let failed = s.loader_reported_failure(
                        pending.assignment.server_id,
                        pending.assignment.incarnation,
                        loader_session,
                        pid,
                        pending.assignment.epoch,
                        pending.operation,
                    );
                    let dead = failed.is_some()
                        || s.owner_is_dead(
                            pending.assignment.server_id,
                            pending.assignment.incarnation,
                            loader_session,
                            now,
                            hb_timeout,
                        );
                    if dead {
                        if let Some((target, inc)) = s.select_target(
                            catalog,
                            pending.assignment.server_id,
                            pending.assignment.server_id,
                            pending.assignment.incarnation,
                            now,
                            hb_timeout,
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
    }

    // Phase B: Initiate automatic failover for serving routes whose owner lost liveness.
    let max_conc = config.max_concurrent_recoveries.max(1);
    if unfinished_transfers.len() >= max_conc {
        return None;
    }

    for (&pid, route) in &catalog.map.routes {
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
        let Some(spec) = find_spec(catalog, pid) else {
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
        if let Some((target, inc)) = s.select_target(
            catalog,
            route.server_id,
            route.server_id,
            route.incarnation,
            now,
            hb_timeout,
        ) {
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

    None
}

/// Spawn the cancellable leader-only failover reconciler loop.
pub(crate) fn spawn_reconciler(
    local: Arc<Local>,
    liveness: Arc<LivenessTracker>,
    metrics: Arc<FailoverMetrics>,
    config: FailoverConfig,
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
            liveness.sync_term(view.term, now);
            let Some(change) =
                plan_reconcile_step(view.term, &view.catalog, &liveness, &metrics, &config, now)
            else {
                continue;
            };
            let cmd = Command {
                term: view.term,
                request: Uuid::new_v4(),
                expected_revision: view.catalog.map.revision,
                change: change.clone(),
            };
            match local.execute(cmd).await {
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
                Ok(Err(_)) | Err(_) => {
                    // Ambiguous or stale term/revision: re-read authoritative state next tick.
                }
            }
        }
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use partition_api::control::{PsRangeStatus, Server};
    use partition_api::{RangePartition, TableId};

    fn apply_ok(catalog: &mut Catalog, term: u64, change: Change) -> Uuid {
        let req = Uuid::new_v4();
        catalog
            .apply(
                Command {
                    term,
                    request: req,
                    expected_revision: catalog.map.revision,
                    change,
                },
                term,
            )
            .expect("apply change");
        req
    }

    fn hb(server: &Server, session: Uuid, domain: &str, sc: u8, ready: bool) -> PsHeartbeat {
        PsHeartbeat {
            server_id: server.id,
            incarnation: server.incarnation,
            session,
            endpoint: server.endpoint.clone(),
            ready,
            draining: false,
            failure_domain: domain.into(),
            storage_class: sc,
            replication_factor: 2,
            capacity_ranges: 8,
            hosted_ranges: 0,
            supports_managed_failover: true,
            ranges: vec![],
        }
    }

    #[test]
    fn reconciler_waits_grace_and_grant_expiry_and_prefers_distinct_domain() {
        let mut catalog = Catalog::default();
        let s1 = Server {
            id: 1,
            incarnation: Uuid::new_v4(),
            endpoint: "127.0.0.1:7901".into(),
        };
        let s2 = Server {
            id: 2,
            incarnation: Uuid::new_v4(),
            endpoint: "127.0.0.1:7902".into(),
        };
        let s3 = Server {
            id: 3,
            incarnation: Uuid::new_v4(),
            endpoint: "127.0.0.1:7903".into(),
        };
        apply_ok(
            &mut catalog,
            1,
            Change::Bootstrap {
                table: TableId(1),
                partitions: vec![PartitionSpec {
                    range: RangePartition {
                        id: PartitionId(10),
                        table: TableId(1),
                        lower: None,
                        upper: None,
                    },
                    generation: Uuid::new_v4(),
                    binding: "file:///tmp/ctrl/10".into(),
                    managed_failover: true,
                }],
            },
        );
        for s in [&s1, &s2, &s3] {
            apply_ok(&mut catalog, 1, Change::Register(s.clone()));
        }
        let op = apply_ok(
            &mut catalog,
            1,
            Change::Assign {
                partition: PartitionId(10),
                expected_epoch: 0,
                server_id: s1.id,
                incarnation: s1.incarnation,
            },
        );
        let sess1 = Uuid::new_v4();
        apply_ok(
            &mut catalog,
            1,
            Change::Claim {
                partition: PartitionId(10),
                operation: op,
                session: sess1,
                incarnation: s1.incarnation,
            },
        );
        apply_ok(
            &mut catalog,
            1,
            Change::Ready {
                session: sess1,
                recovery: None,
                partition: PartitionId(10),
                operation: op,
                epoch: 1,
                server_id: s1.id,
                incarnation: s1.incarnation,
            },
        );

        let liveness = LivenessTracker::default();
        let metrics = FailoverMetrics::default();
        let cfg = FailoverConfig {
            enabled: true,
            reconcile_interval_ms: 100,
            heartbeat_timeout_ms: 1_000,
            grant_expiry_wait_ms: 5_500,
            max_concurrent_recoveries: 2,
            retry_backoff_ms: 500,
        };
        let t0 = Instant::now();
        let sess2 = Uuid::new_v4();
        let sess3 = Uuid::new_v4();
        liveness.record_heartbeat(1, hb(&s1, sess1, "az-a", 2, true), t0);
        liveness.record_heartbeat(1, hb(&s2, sess2, "az-a", 2, true), t0);
        liveness.record_heartbeat(1, hb(&s3, sess3, "az-b", 2, true), t0);

        // Healthy at t0 + 500ms -> no failover.
        assert!(
            plan_reconcile_step(
                1,
                &catalog,
                &liveness,
                &metrics,
                &cfg,
                t0 + Duration::from_millis(500)
            )
            .is_none()
        );

        // Refresh s2 & s3 at t0 + 1200ms while s1 goes silent -> BeginFailover picks s3 (distinct az-b!).
        let t1 = t0 + Duration::from_millis(1200);
        liveness.record_heartbeat(1, hb(&s2, sess2, "az-a", 2, true), t1);
        liveness.record_heartbeat(1, hb(&s3, sess3, "az-b", 2, true), t1);
        let begin = plan_reconcile_step(1, &catalog, &liveness, &metrics, &cfg, t1)
            .expect("expected BeginFailover");
        assert_eq!(
            begin,
            Change::BeginFailover {
                partition: PartitionId(10),
                expected_epoch: 1,
                target: s3.id,
                incarnation: s3.incarnation,
            }
        );
        let move_op = apply_ok(&mut catalog, 1, begin);

        // Before grant_expiry_wait_ms (5.5s), GrantFencing MUST NOT be emitted!
        assert!(
            plan_reconcile_step(
                1,
                &catalog,
                &liveness,
                &metrics,
                &cfg,
                t1 + Duration::from_secs(4)
            )
            .is_none()
        );

        // Leadership change to term 2 restarts the grant expiry wait!
        let t2 = t1 + Duration::from_secs(5);
        assert!(plan_reconcile_step(2, &catalog, &liveness, &metrics, &cfg, t2).is_none());
        assert!(
            plan_reconcile_step(
                2,
                &catalog,
                &liveness,
                &metrics,
                &cfg,
                t2 + Duration::from_secs(4)
            )
            .is_none()
        );

        // After full 5.5s under term 2, GrantFencing fires!
        let t3 = t2 + Duration::from_millis(5_600);
        let grant = plan_reconcile_step(2, &catalog, &liveness, &metrics, &cfg, t3)
            .expect("expected GrantFencing");
        assert_eq!(
            grant,
            Change::GrantFencing {
                partition: PartitionId(10),
                operation: move_op,
                source_epoch: 1,
            }
        );
        apply_ok(&mut catalog, 2, grant);

        // If s3 claims and reports PsRangeState::Failed, reconciler issues a new BeginFailover to s2!
        apply_ok(
            &mut catalog,
            2,
            Change::Claim {
                partition: PartitionId(10),
                operation: move_op,
                session: sess3,
                incarnation: s3.incarnation,
            },
        );
        liveness.record_heartbeat(2, hb(&s2, sess2, "az-a", 2, true), t3);
        let mut s3_failed = hb(&s3, sess3, "az-b", 2, true);
        s3_failed.ranges.push(PsRangeStatus {
            partition_id: 10,
            epoch: 2,
            operation: Some(move_op),
            state: PsRangeState::Failed,
            error: "storage failure".into(),
        });
        liveness.record_heartbeat(2, s3_failed, t3);
        let retry = plan_reconcile_step(2, &catalog, &liveness, &metrics, &cfg, t3)
            .expect("expected BeginFailover after claimed load failure");
        assert_eq!(
            retry,
            Change::BeginFailover {
                partition: PartitionId(10),
                expected_epoch: 2,
                target: s2.id,
                incarnation: s2.incarnation,
            }
        );
    }
}
