//! Recover from SQL decisions. Neither a discovery scan nor an expiry event
//! grants permission to publish or to delete a Will.
//!
//! The normal controller runs one page per work state and session GC every
//! 250 ms, and checks connected owners every second. It may be Kafka-only
//! or redirect-only. Other serving MQTT brokers therefore also scan, staggered
//! by broker ID, every 1 s (work and GC) and 2 s (owners). These are discovery
//! intervals, not guarantees about backend latency or a multi-page backlog.
//! Overlap is safe: SQL fences lifecycle decisions and KV fences dispatch.

use std::collections::HashSet;
use std::sync::atomic::Ordering;
use std::sync::{Arc, OnceLock};
use std::time::Duration;

use broker_core::errors::{BrokerError, DatabaseSnafu};
use broker_kv::{Cursor, Key, PageLimit, Query, Scan, TableId};
use bytes::Bytes;
use log::{info, warn};
use snafu::ResultExt;
use sqlx::{MySql, QueryBuilder};
use tokio::sync::{Notify, broadcast, mpsc, oneshot, watch};
use tokio::task::{JoinHandle, JoinSet};
use tokio::time::{self, MissedTickBehavior};
use uuid::Uuid;

use super::WillCoordinator;
use crate::session_store::{
    NS_SESSION, PurgeMarker, SessionRoot, SessionRowKey, WillDecision, parse_session_row_key,
};
use crate::store::{DisconnectOutcome, PendingClose};
use crate::will_store::{NS_WILL, parse_row_key};
use crate::will_work::{ABORTED_TOMBSTONE_GRACE_MS, WillWork, WorkState};

const PAGE: u32 = 256;
const TICK: Duration = Duration::from_millis(250);
const WORKERS_PER_STATE: usize = 4;
const ORPHAN_GRACE: Duration = Duration::from_secs(1);

type CloseRequest = (PendingClose, oneshot::Sender<bool>);

#[derive(Default)]
pub(super) struct Recovery {
    closes: OnceLock<mpsc::Sender<CloseRequest>>,
    ready: Notify,
    purge: Notify,
    #[cfg(feature = "fault-injection")]
    fail_after_cleanup: std::sync::atomic::AtomicUsize,
}

/// Freeze the upper bound during a pass. A rescheduled row must not keep
/// appearing ahead of older failures or prevent wrapping to newly due work.
#[derive(Default)]
struct WakePage {
    cutoff: u64,
    after: Option<(u64, Uuid)>,
}

#[derive(Default)]
struct OwnerPage {
    after: Option<(i32, u64)>,
    sessions: Option<String>,
}

/// Tick counts at 250 ms resolution. Promotion to controller always starts
/// an immediate pass; busy loops skip missed ticks rather than burst.
#[derive(Clone, Copy)]
struct Cadence {
    primary: u32,
    fallback: u32,
}

impl Cadence {
    const WORK: Self = Self {
        primary: 1,
        fallback: 4,
    };
    const OWNERS: Self = Self {
        primary: 4,
        fallback: 8,
    };
    const METRICS: Self = Self {
        primary: 40,
        fallback: 240,
    };
    const AUDIT: Self = Self {
        primary: 120,
        fallback: 480,
    };
    const SESSION_AUDIT: Self = Self {
        primary: 240,
        fallback: 960,
    };

    fn due(self, tick: u32, controller: bool, broker_id: i32) -> bool {
        if controller {
            tick.is_multiple_of(self.primary)
        } else {
            tick % self.fallback == broker_id.unsigned_abs() % self.fallback
        }
    }
}

struct Schedule {
    ticker: time::Interval,
    cadence: Cadence,
    tick: u32,
    controller: bool,
}

impl Schedule {
    fn new(cadence: Cadence) -> Self {
        let mut ticker = time::interval(TICK);
        ticker.set_missed_tick_behavior(MissedTickBehavior::Skip);
        Self {
            ticker,
            cadence,
            tick: 0,
            controller: false,
        }
    }

    async fn wait(&mut self, coordinator: &WillCoordinator) {
        let registry = &coordinator.ctx.registry;
        loop {
            self.ticker.tick().await;
            let controller = registry.is_controller();
            if controller && !self.controller {
                self.tick = 0;
            }
            self.controller = controller;
            let due = self
                .cadence
                .due(self.tick, controller, registry.local().broker_id);
            self.tick = self.tick.wrapping_add(1);
            if due && registry.is_registered_alive() {
                return;
            }
        }
    }
}

fn retry_delay_ms(retries: u32, id: Uuid) -> u64 {
    // Stable per-job jitter; even a long string of failures must leave a
    // finite wake hint. Never move the MQTT deadline itself.
    let base = 250_u64 << retries.min(4);
    base + (id.as_u128() as u64 % (base / 4))
}

impl WillCoordinator {
    fn serves_wills(&self) -> bool {
        self.ctx.kv.is_some()
            && self
                .ctx
                .config
                .mqtt_server_reference
                .as_deref()
                .is_none_or(str::is_empty)
    }

    pub fn notify_purge(&self) {
        self.recovery.purge.notify_one();
    }

    pub fn spawn_background(
        self: &Arc<Self>,
        shutdown: watch::Receiver<bool>,
    ) -> Vec<JoinHandle<()>> {
        if !self.serves_wills() {
            return Vec::new();
        }
        let (tx, rx) = mpsc::channel(PAGE as usize);
        assert!(
            self.recovery.closes.set(tx).is_ok(),
            "Will workers already started"
        );
        let mut tasks = vec![
            supervised(shutdown.clone(), self.clone().retry_closes(rx)),
            supervised(shutdown.clone(), self.clone().reconcile_owners()),
            supervised(shutdown.clone(), self.clone().expire_sessions()),
            supervised(shutdown.clone(), self.clone().purge_generations()),
            supervised(shutdown.clone(), self.clone().audit_wills()),
            supervised(shutdown.clone(), self.clone().audit_sessions()),
            supervised(shutdown.clone(), self.clone().sample_backlog()),
        ];
        // Independent budgets: a stalled publish must not prevent timer
        // promotion, session GC, staging expiry or cleanup.
        for state in [
            WorkState::Waiting,
            WorkState::Ready,
            WorkState::Staging,
            WorkState::Cleanup,
        ] {
            tasks.push(supervised(shutdown.clone(), self.clone().sweep_loop(state)));
        }
        tasks
    }

    /// Return true once the worker confirms a commit or a superseding lease.
    /// The connection task keeps the decision for local drain on worker shutdown.
    pub(crate) async fn retry_close(&self, close: &PendingClose) -> bool {
        let Some(queue) = self.recovery.closes.get() else {
            return false;
        };
        let mut delay = Duration::from_millis(50);
        loop {
            let Ok(slot) = queue.reserve().await else {
                return false;
            };
            let (tx, rx) = oneshot::channel();
            slot.send((close.clone(), tx));
            match rx.await {
                Ok(true) => return true,
                Err(_) => return false,
                Ok(false) => {
                    // Rejoin the tail instead of monopolizing a worker.
                    tokio::select! {
                        _ = queue.closed() => return false,
                        _ = time::sleep(delay) => {}
                    }
                    delay = (delay * 2).min(Duration::from_secs(2));
                }
            }
        }
    }

    async fn retry_closes(self: Arc<Self>, mut requests: mpsc::Receiver<CloseRequest>) {
        // This worker runs on every MQTT broker, not only on the controller.
        while let Some((close, ack)) = requests.recv().await {
            self.ctx
                .metrics
                .mqtt_will_close_retries_total
                .fetch_add(1, Ordering::Relaxed);
            let result = self.store.disconnect_session(&close).await;
            if matches!(
                result,
                Ok(DisconnectOutcome::Updated {
                    ready_will_id: Some(_)
                })
            ) {
                self.recovery.ready.notify_one();
            }
            if let Err(e) = &result {
                warn!("retrying MQTT session close: {e}");
            }
            // Ready work is durable. Do not block other close decisions on
            // publication, or start a second dispatcher during shutdown.
            let _ = ack.send(result.is_ok());
        }
    }

    async fn sweep_loop(self: Arc<Self>, state: WorkState) {
        let mut schedule = Schedule::new(Cadence::WORK);
        let mut page = WakePage::default();
        loop {
            tokio::select! {
                _ = schedule.wait(&self) => {}
                _ = self.recovery.ready.notified(), if state == WorkState::Ready => {}
            }
            if !self.ctx.registry.is_registered_alive() {
                page = WakePage::default();
                continue;
            }
            if let Err(e) = self.sweep_page(state, &mut page).await {
                warn!("MQTT Will {state:?} discovery failed: {e}");
            }
        }
    }

    /// Run a bounded pass without relying on an expiry event or timer tick.
    pub async fn sweep_due_wills(self: &Arc<Self>) {
        if !self.serves_wills() {
            return;
        }
        for state in [
            WorkState::Staging,
            WorkState::Waiting,
            WorkState::Ready,
            WorkState::Cleanup,
        ] {
            if let Err(e) = self.sweep_page(state, &mut WakePage::default()).await {
                warn!("MQTT Will {state:?} discovery failed: {e}");
            }
        }
    }

    async fn sweep_page(
        self: &Arc<Self>,
        state: WorkState,
        page: &mut WakePage,
    ) -> Result<(), BrokerError> {
        let now = self.store.will_now_ms().await?;
        if page.after.is_none() {
            page.cutoff = now;
        }
        let rows = self
            .store
            .list_will_work(state, page.cutoff, page.after, PAGE)
            .await?;
        page.after = rows.next;

        let mut workers = JoinSet::new();
        for work in rows.rows {
            if !self.ctx.registry.is_registered_alive() {
                break;
            }
            if workers.len() == WORKERS_PER_STATE {
                join_worker(&mut workers).await;
            }
            let me = self.clone();
            workers.spawn(async move {
                let result = me.process_work(&work, now).await;
                if let Err(e) = &result {
                    warn!("MQTT Will {} {:?} failed: {e}", work.will_id, work.state);
                }
                // dispatch can also return Ok when another claimant is busy.
                // A winning finish changes the state/version, so retry_will
                // then affects zero rows. Only detached work has mutable hints.
                if (work.state == WorkState::Ready
                    || (work.state == WorkState::Cleanup && result.is_err()))
                    && let Err(e) = me.defer_work(&work, now).await
                {
                    warn!("failed to reschedule MQTT Will {}: {e}", work.will_id);
                }
            });
        }
        while !workers.is_empty() {
            join_worker(&mut workers).await;
        }
        Ok(())
    }

    async fn process_work(&self, work: &WillWork, now: u64) -> Result<(), BrokerError> {
        match work.state {
            WorkState::Staging => {
                if self.store.reap_will(work, now).await? {
                    self.ctx
                        .metrics
                        .mqtt_will_staging_timeouts_total
                        .fetch_add(1, Ordering::Relaxed);
                }
            }
            WorkState::Waiting => {
                if self.store.promote_waiting_will(work).await? {
                    self.recovery.ready.notify_one();
                }
            }
            WorkState::Ready => self.dispatch(&work.client_id, work.will_id).await?,
            WorkState::Cleanup => {
                self.wills.cleanup(&work.client_id, work.will_id).await?;
                #[cfg(feature = "fault-injection")]
                if self
                    .recovery
                    .fail_after_cleanup
                    .try_update(Ordering::Relaxed, Ordering::Relaxed, |n| n.checked_sub(1))
                    .is_ok()
                {
                    return broker_core::errors::InternalSnafu {
                        message: "injected interruption after MQTT Will KV cleanup",
                    }
                    .fail();
                }
                if let Some((decision, rev)) = self
                    .store
                    .session_store()
                    .get_will_decision(&work.client_id, work.will_id)
                    .await?
                {
                    match decision {
                        WillDecision::Aborted { aborted_at_ms } => {
                            let release_at =
                                aborted_at_ms.saturating_add(ABORTED_TOMBSTONE_GRACE_MS);
                            if now >= release_at {
                                self.store
                                    .session_store()
                                    .delete_will_decision(&work.client_id, work.will_id, rev)
                                    .await?;
                            }
                            // Keep the 26-byte KV Aborted tombstone until grace elapses (collected
                            // by `audit_sessions`), while removing the SQL work row immediately.
                        }
                        WillDecision::Cancelled { .. } | WillDecision::Ready { .. } => {
                            self.store
                                .session_store()
                                .delete_will_decision(&work.client_id, work.will_id, rev)
                                .await?;
                        }
                        WillDecision::Armed { .. } | WillDecision::Waiting { .. } => {
                            self.store
                                .sync_will_work_from_decision(
                                    &work.client_id,
                                    work.will_id,
                                    decision,
                                    rev,
                                    now,
                                )
                                .await?;
                            return Ok(());
                        }
                    }
                }
                self.store.remove_will_work(work).await?;
            }
            WorkState::Armed => unreachable!("connected owners have no wake time"),
        }
        Ok(())
    }

    #[cfg(feature = "fault-injection")]
    pub fn arm_fail_after_cleanup(&self, count: usize) {
        self.recovery
            .fail_after_cleanup
            .store(count, Ordering::Relaxed);
    }

    async fn defer_work(&self, work: &WillWork, now: u64) -> Result<(), BrokerError> {
        let wake = now.saturating_add(retry_delay_ms(work.retry_count, work.will_id));
        if self.store.retry_will(work, wake).await? {
            self.ctx
                .metrics
                .mqtt_will_retries_total
                .fetch_add(1, Ordering::Relaxed);
        }
        Ok(())
    }

    async fn expire_sessions(self: Arc<Self>) {
        let mut schedule = Schedule::new(Cadence::WORK);
        let mut after = None;
        let mut cutoff = 0;
        loop {
            schedule.wait(&self).await;
            if after.is_none() {
                match self.store.will_now_ms().await {
                    Ok(now) => cutoff = now,
                    Err(e) => {
                        warn!("failed to read MQTT session expiry clock: {e}");
                        continue;
                    }
                }
            }
            let sessions = self
                .store
                .list_expired_sessions(
                    cutoff,
                    after
                        .as_ref()
                        .map(|(ms, id): &(u64, String)| (*ms, id.as_str())),
                    PAGE,
                )
                .await;
            let sessions = match sessions {
                Ok(rows) => rows,
                Err(e) => {
                    warn!("failed to list expired MQTT sessions: {e}");
                    continue;
                }
            };
            after = if sessions.len() == PAGE as usize {
                sessions
                    .last()
                    .and_then(|(id, lease)| Some((lease.expires_at_ms?, id.clone())))
            } else {
                None
            };
            for (client_id, lease) in sessions {
                match self.store.expire_session(&client_id, &lease).await {
                    Ok(Some(_)) => {
                        self.recovery.ready.notify_one();
                        self.recovery.purge.notify_one();
                    }
                    Ok(None) => self.recovery.purge.notify_one(),
                    Err(e) => warn!("MQTT session expiry failed: {e}"),
                }
            }
        }
    }

    async fn purge_generations(self: Arc<Self>) {
        let mut schedule = Schedule::new(Cadence::WORK);
        loop {
            tokio::select! {
                _ = schedule.wait(&self) => {}
                _ = self.recovery.purge.notified() => {}
            }
            if !self.ctx.registry.is_registered_alive() {
                continue;
            }
            if let Err(e) = self.sweep_due_purges().await {
                warn!("MQTT generation purge sweep failed: {e}");
            }
        }
    }

    /// Run one bounded page of dead-generation KV child purges (`broker_mqtt_purge_work`).
    pub async fn sweep_due_purges(self: &Arc<Self>) -> Result<(), BrokerError> {
        if !self.serves_wills() {
            return Ok(());
        }
        let now = self.store.will_now_ms().await?;
        let rows = self.store.list_due_purge_work(now, None, PAGE).await?;
        let mut workers = JoinSet::new();
        for work in rows {
            if !self.ctx.registry.is_registered_alive() {
                break;
            }
            if workers.len() == WORKERS_PER_STATE {
                join_worker(&mut workers).await;
            }
            let me = self.clone();
            workers.spawn(async move {
                match me
                    .store
                    .session_store()
                    .purge_generation(&work.client_id, work.generation)
                    .await
                {
                    Ok(deleted) => {
                        if deleted > 0 {
                            me.ctx
                                .metrics
                                .mqtt_session_purge_rows_deleted_total
                                .fetch_add(deleted, Ordering::Relaxed);
                        }
                        if let Err(e) = me
                            .store
                            .remove_purge_work(&work.client_id, work.generation)
                            .await
                        {
                            warn!(
                                "failed to remove MQTT purge work for '{}': {e}",
                                work.client_id
                            );
                        }
                    }
                    Err(e) => {
                        warn!(
                            "MQTT generation purge failed for '{}'/{}: {e}",
                            work.client_id, work.generation
                        );
                        let wake =
                            now.saturating_add(retry_delay_ms(work.retry_count, work.generation));
                        let _ = me
                            .store
                            .retry_purge_work(&work.client_id, work.generation, wake)
                            .await;
                    }
                }
            });
        }
        while !workers.is_empty() {
            join_worker(&mut workers).await;
        }
        Ok(())
    }

    async fn reconcile_owners(self: Arc<Self>) {
        let mut events = self.ctx.registry.subscribe_expired();
        let mut schedule = Schedule::new(Cadence::OWNERS);
        let mut page = OwnerPage::default();
        loop {
            let event = tokio::select! {
                _ = schedule.wait(&self) => None,
                result = events.recv() => match result {
                    Err(broadcast::error::RecvError::Closed) => return,
                    _ if !self.ctx.registry.is_controller() => continue,
                    Ok(event) => Some(event),
                    Err(broadcast::error::RecvError::Lagged(_)) => None,
                },
            };
            if let Some(event) = event {
                self.sweep_dead_broker(event.broker_id, event.incarnation_id)
                    .await;
            } else if let Err(e) = self.sweep_owners(&mut page).await {
                warn!("MQTT session owner discovery failed: {e}");
            }
        }
    }

    async fn sweep_owners(&self, page: &mut OwnerPage) -> Result<(), BrokerError> {
        let live = self.ctx.registry.refresh_now().await?;
        if !self.ctx.registry.is_registered_alive() {
            return Ok(());
        }
        if let (Some((broker, incarnation)), Some(cursor)) = (page.after, page.sessions.take()) {
            page.sessions = self
                .recover_owner_page(broker, incarnation, Some(cursor), "membership scan")
                .await?;
            return Ok(());
        }
        let members: HashSet<_> = live
            .into_iter()
            .map(|b| (b.broker_id, b.incarnation_id))
            .collect();
        let owners = self.store.list_connected_owners(page.after, PAGE).await?;
        // One bounded session page per tick, including on a fallback broker.
        // Move past a failing owner; a fresh pass will revisit its failures.
        for &(broker, incarnation) in &owners {
            page.after = Some((broker, incarnation));
            if !members.contains(&(broker, incarnation)) {
                page.sessions = self
                    .recover_owner_page(broker, incarnation, None, "membership scan")
                    .await?;
                if page.sessions.is_none()
                    && owners.len() < PAGE as usize
                    && page.after.as_ref() == owners.last()
                {
                    page.after = None;
                }
                return Ok(());
            }
        }
        if owners.len() < PAGE as usize {
            page.after = None;
        }
        Ok(())
    }

    /// Events accelerate the sweep but cannot override fresh membership.
    pub async fn sweep_dead_broker(&self, broker: i32, incarnation: u64) {
        if !self.serves_wills() {
            return;
        }
        if let Err(e) = self.ctx.registry.refresh_now().await {
            warn!("MQTT membership refresh failed: {e}");
        } else if let Err(e) = self
            .recover_owner_page(broker, incarnation, None, "expiry hint")
            .await
        {
            warn!("MQTT owner {broker}/{incarnation} recovery failed: {e}");
        }
    }

    async fn recover_owner_page(
        &self,
        broker: i32,
        incarnation: u64,
        cursor: Option<String>,
        source: &str,
    ) -> Result<Option<String>, BrokerError> {
        // First confirmed loss is durable even when the process stops after
        // fencing, a page fails, or subsequent incarnations replace this one.
        let Some(closed_at) = self.ctx.registry.confirm_dead(broker, incarnation).await? else {
            return Ok(None);
        };
        let rows = self
            .store
            .list_connected_sessions_by_broker(broker, incarnation, cursor.as_deref(), PAGE)
            .await?;
        for (client, lease) in &rows {
            match self
                .store
                .recover_orphaned_session(client, lease, closed_at)
                .await
            {
                Ok(Some(outcome)) => {
                    if outcome.ready_will_id.is_some() {
                        self.recovery.ready.notify_one();
                    }
                    self.recovery.purge.notify_one();
                    self.ctx
                        .metrics
                        .mqtt_will_orphan_recoveries_total
                        .fetch_add(1, Ordering::Relaxed);
                    info!(
                        "recovered MQTT session of dead owner {broker}/{incarnation} via {source}, ready Will: {:?}",
                        outcome.ready_will_id
                    );
                }
                Ok(None) => {}
                Err(e) => {
                    warn!("MQTT owner {broker}/{incarnation} close failed; will rescan: {e}")
                }
            }
        }

        // Also sweep `Staging` Wills owned by this dead incarnation so a broker that crashed
        // between KV `acquire_session_lease` commit and SQL `broker_mqtt_session_index` sync
        // recovers immediately upon confirmed death without waiting 30 s!
        let staging = self
            .store
            .list_staging_wills_by_owner(broker, incarnation, None, PAGE)
            .await?;
        let now = if staging.is_empty() {
            0
        } else {
            self.store.will_now_ms().await?
        };
        for work in staging {
            if let Some(live_lease) = self.store.load_session(&work.client_id).await?
                && live_lease.connected
                && live_lease.broker_id == broker
                && live_lease.incarnation_id == incarnation
            {
                match self
                    .store
                    .recover_orphaned_session(&work.client_id, &live_lease, closed_at)
                    .await
                {
                    Ok(Some(outcome)) => {
                        if outcome.ready_will_id.is_some() {
                            self.recovery.ready.notify_one();
                        }
                        self.recovery.purge.notify_one();
                        self.ctx
                            .metrics
                            .mqtt_will_orphan_recoveries_total
                            .fetch_add(1, Ordering::Relaxed);
                    }
                    Ok(None) => {}
                    Err(e) => warn!(
                        "dead-owner Staging orphan recovery failed for '{}': {e}",
                        work.client_id
                    ),
                }
            } else {
                // Dead broker never committed KV activation; fence Aborted immediately!
                let _ = self
                    .store
                    .fence_and_abort_will(&work.client_id, work.will_id, now)
                    .await;
            }
        }
        if rows.len() == PAGE as usize {
            Ok(rows.last().map(|(id, _)| id.clone()))
        } else {
            Ok(None)
        }
    }

    /// Sample independently from the due path. A failed or backoff-delayed
    /// job is still overdue relative to its original MQTT deadline.
    async fn sample_backlog(self: Arc<Self>) {
        let metrics = &self.ctx.metrics;
        let mut schedule = Schedule::new(Cadence::METRICS);
        loop {
            schedule.wait(&self).await;
            if let Err(e) = broker_core::cluster::gc_incarnation_deaths(&self.ctx.store).await {
                warn!("failed to collect old broker death records: {e}");
            }
            let mut counts = [0_u64; 5];
            let mut overdue = 0;
            let rows = sqlx::query_as::<_, (u8, u64, Option<u64>)>(
                "SELECT state, CAST(COUNT(*) AS UNSIGNED), MIN(due_at_ms)
                     FROM broker_mqtt_will_work GROUP BY state",
            )
            .fetch_all(self.store.pool())
            .await;
            let (Ok(rows), Ok(now)) = (rows, self.store.will_now_ms().await) else {
                warn!("failed to sample MQTT Will backlog");
                continue;
            };
            for (state, count, due) in rows {
                if let Some(slot) = counts.get_mut(usize::from(state)) {
                    *slot = count;
                }
                if (state == WorkState::Waiting as u8 || state == WorkState::Ready as u8)
                    && let Some(due) = due
                {
                    overdue = overdue.max(now.saturating_sub(due));
                }
            }
            for (gauge, count) in metrics.mqtt_will_work.iter().zip(counts) {
                gauge.store(count, Ordering::Relaxed);
            }
            metrics
                .mqtt_will_oldest_overdue_ms
                .store(overdue, Ordering::Relaxed);
            if let Ok(purge_backlog) = self.store.count_purge_work().await {
                metrics
                    .mqtt_session_purge_backlog
                    .store(purge_backlog, Ordering::Relaxed);
            }
        }
    }

    /// Throttled background scan of `NS_SESSION = 4` reconciling any KV -> SQL discovery drift
    /// (e.g. a broker crashing in the ~1 ms gap between KV commit and SQL index sync).
    async fn audit_sessions(self: Arc<Self>) {
        let Some(kv) = &self.ctx.kv else {
            return;
        };
        let table = TableId(self.ctx.config.mqtt_retained_table_id);
        let mut scan = SessionAuditScan::default();
        let mut schedule = Schedule::new(Cadence::SESSION_AUDIT);
        let mut stalls = 0_u32;
        let limit = PageLimit {
            items: 512,
            bytes: 1024 * 1024,
        };
        loop {
            if scan.cursor.is_none() && stalls == 0 {
                schedule.wait(&self).await;
            }
            if !self.ctx.registry.is_registered_alive() {
                scan = SessionAuditScan::default();
                stalls = 0;
                continue;
            }
            let query = scan.query(table);
            match kv.scan(query, limit, scan.cursor.take()).await {
                Ok(page) => {
                    let now = match self.store.will_now_ms().await {
                        Ok(t) => t,
                        Err(_) => {
                            time::sleep(Duration::from_millis(50)).await;
                            continue;
                        }
                    };
                    for (key, rec) in page.rows {
                        if !scan.advance(&key) {
                            continue;
                        }
                        stalls = 0;
                        let Ok(client_id) = std::str::from_utf8(&key.partition.key) else {
                            continue;
                        };
                        match parse_session_row_key(&key.row) {
                            Some(SessionRowKey::Root) => match SessionRoot::decode(rec.value) {
                                Ok(root) => {
                                    if self
                                        .store
                                        .reconcile_session_index_from_kv(
                                            client_id,
                                            &root,
                                            rec.revision,
                                        )
                                        .await
                                        .is_ok()
                                    {
                                        self.ctx
                                            .metrics
                                            .mqtt_session_reconciled_drift_total
                                            .fetch_add(1, Ordering::Relaxed);
                                    }
                                }
                                Err(e) => {
                                    self.ctx
                                        .metrics
                                        .mqtt_session_corrupt_records_total
                                        .fetch_add(1, Ordering::Relaxed);
                                    warn!("corrupt SessionRoot in audit_sessions: {e}");
                                }
                            },
                            Some(SessionRowKey::WillDecision(will_id)) => {
                                match WillDecision::decode(rec.value, will_id) {
                                    Ok(WillDecision::Aborted { aborted_at_ms }) => {
                                        if now
                                            >= aborted_at_ms
                                                .saturating_add(ABORTED_TOMBSTONE_GRACE_MS)
                                        {
                                            let _ = self
                                                .store
                                                .session_store()
                                                .delete_will_decision(
                                                    client_id,
                                                    will_id,
                                                    rec.revision,
                                                )
                                                .await;
                                        }
                                    }
                                    Ok(dec) => {
                                        let _ = self
                                            .store
                                            .sync_will_work_from_decision(
                                                client_id,
                                                will_id,
                                                dec,
                                                rec.revision,
                                                now,
                                            )
                                            .await;
                                    }
                                    Err(e) => {
                                        self.ctx
                                            .metrics
                                            .mqtt_session_corrupt_records_total
                                            .fetch_add(1, Ordering::Relaxed);
                                        warn!(
                                            "corrupt WillDecision {will_id} in audit_sessions: {e}"
                                        );
                                    }
                                }
                            }
                            Some(SessionRowKey::PurgeMarker(gen_id)) => {
                                match PurgeMarker::decode(rec.value, gen_id) {
                                    Ok(marker) => {
                                        let _ = self
                                            .store
                                            .enqueue_purge_work(
                                                client_id,
                                                marker.generation,
                                                marker.created_at_ms,
                                                now,
                                            )
                                            .await;
                                        self.recovery.purge.notify_one();
                                    }
                                    Err(e) => {
                                        self.ctx
                                            .metrics
                                            .mqtt_session_corrupt_records_total
                                            .fetch_add(1, Ordering::Relaxed);
                                        warn!(
                                            "corrupt PurgeMarker {gen_id} in audit_sessions: {e}"
                                        );
                                    }
                                }
                            }
                            Some(SessionRowKey::Child { .. }) | None => {}
                        }
                    }
                    scan.cursor = page.next;
                    if scan.cursor.is_none() {
                        scan = SessionAuditScan::default();
                        stalls = 0;
                    } else {
                        // Throttle between pages so audit never starves hot session shards.
                        time::sleep(Duration::from_millis(50)).await;
                    }
                }
                Err(e) => {
                    scan.restart();
                    stalls = stalls.saturating_add(1);
                    if matches!(e, broker_kv::Error::StaleCursor { .. }) {
                        self.ctx
                            .metrics
                            .mqtt_session_stale_cursor_restarts_total
                            .fetch_add(1, Ordering::Relaxed);
                    } else {
                        warn!("MQTT session audit scan failed: {e}");
                    }
                    if stalls >= 8 {
                        stalls = 0;
                    } else {
                        time::sleep(Duration::from_millis(10 << stalls)).await;
                    }
                }
            }
        }
    }

    /// A stage RPC can land after its timed-out reservation was cleaned up.
    /// This audit only discovers garbage; it never dispatches scanned bytes.
    async fn audit_wills(self: Arc<Self>) {
        let Some(kv) = &self.ctx.kv else {
            return;
        };
        let table = TableId(self.ctx.config.mqtt_retained_table_id);
        let mut scan = AuditScan::default();
        let mut schedule = Schedule::new(Cadence::AUDIT);
        let mut stalls = 0_u32;
        loop {
            if scan.cursor.is_none() && stalls == 0 {
                schedule.wait(&self).await;
            }
            if !self.ctx.registry.is_registered_alive() {
                scan = AuditScan::default();
                stalls = 0;
                continue;
            }
            let query = scan.query(table);
            match kv
                .scan(query, PageLimit::default(), scan.cursor.take())
                .await
            {
                Ok(page) => {
                    let mut candidates = HashSet::new();
                    for (key, _) in page.rows {
                        if !scan.advance(&key) {
                            continue;
                        }
                        stalls = 0;
                        if let Ok(client_id) = std::str::from_utf8(&key.partition.key)
                            && let Some(id) = parse_row_key(&key.row)
                        {
                            candidates.insert((client_id.to_owned(), id));
                        }
                    }
                    if let Err(e) = self.audit_page(candidates).await {
                        warn!("MQTT Will orphan audit deferred: {e}");
                    }
                    scan.cursor = page.next;
                    if scan.cursor.is_none() {
                        scan = AuditScan::default();
                        stalls = 0;
                    } else {
                        // Prefer advancing an existing revision before writes
                        // invalidate it; yield between bounded pages.
                        tokio::task::yield_now().await;
                    }
                }
                Err(e) => {
                    scan.restart();
                    stalls = stalls.saturating_add(1);
                    if matches!(e, broker_kv::Error::StaleCursor { .. }) {
                        self.ctx
                            .metrics
                            .mqtt_will_stale_cursor_restarts_total
                            .fetch_add(1, Ordering::Relaxed);
                    } else {
                        warn!("MQTT Will audit scan failed: {e}");
                    }
                    if stalls >= 8 {
                        warn!(
                            "MQTT Will audit stalled; resuming at the incomplete client next pass"
                        );
                        stalls = 0;
                    } else {
                        time::sleep(Duration::from_millis(10 << stalls)).await;
                    }
                }
            }
        }
    }

    async fn audit_page(&self, mut candidates: HashSet<(String, Uuid)>) -> Result<(), BrokerError> {
        if candidates.is_empty() {
            return Ok(());
        }
        // One batched primary-key lookup for a healthy page, not a round
        // trip per row. Every stage reserves its never-reused UUID first.
        let mut query = QueryBuilder::<MySql>::new(
            "SELECT will_id FROM broker_mqtt_will_work WHERE will_id IN (",
        );
        let mut ids = query.separated(", ");
        for (_, id) in &candidates {
            ids.push_bind(id.as_bytes().as_slice());
        }
        ids.push_unseparated(")");
        let known: HashSet<Vec<u8>> = query
            .build_query_scalar::<Vec<u8>>()
            .persistent(false)
            .fetch_all(self.store.pool())
            .await
            .context(DatabaseSnafu {
                message: "check MQTT Will audit candidates",
            })?
            .into_iter()
            .collect();
        candidates.retain(|(_, id)| !known.contains(id.as_bytes().as_slice()));
        if candidates.is_empty() {
            return Ok(());
        }
        time::sleep(ORPHAN_GRACE).await;
        for (client, id) in candidates {
            if !self.ctx.registry.is_registered_alive() {
                break;
            }
            // Never delete on an unavailable database, a missing work row
            // with a live session reference, or a lost cleanup race.
            if self.store.load_will_work(id).await?.is_some() {
                continue;
            }
            if self
                .store
                .load_session(&client)
                .await?
                .is_some_and(|s| s.active_will_id == Some(id))
            {
                warn!("active MQTT Will {id} is missing its SQL work record");
                continue;
            }
            match self.wills.cleanup(&client, id).await {
                Ok(()) => {
                    self.ctx
                        .metrics
                        .mqtt_will_orphan_cleanups_total
                        .fetch_add(1, Ordering::Relaxed);
                }
                Err(e) => warn!("orphan MQTT Will {id} cleanup deferred: {e}"),
            }
        }
        Ok(())
    }
}

/// A cursor is bound to its exact query. On invalidation, restart at the
/// same ClientID *inclusively*: the group may contain many Will generations.
/// Keep the full high-water key so repeated restarts cannot repeat side effects.
#[derive(Default)]
struct AuditScan {
    start: Bytes,
    cursor: Option<Cursor>,
    last: Option<Key>,
}

impl AuditScan {
    fn query(&self, table: TableId) -> Query {
        Query {
            table,
            scan: Scan::Range {
                namespace: NS_WILL,
                start: self.start.clone(),
                // ClientIDs are exact UTF-8 bytes.
                end: Bytes::from_static(&[0xff]),
            },
        }
    }

    fn advance(&mut self, key: &Key) -> bool {
        if self.last.as_ref().is_some_and(|prev| key <= prev) {
            return false;
        }
        self.last = Some(key.clone());
        true
    }

    fn restart(&mut self) {
        self.cursor = None;
        if let Some(key) = &self.last {
            self.start = key.partition.key.clone();
        }
    }
}

#[derive(Default)]
struct SessionAuditScan {
    start: Bytes,
    cursor: Option<Cursor>,
    last: Option<Key>,
}

impl SessionAuditScan {
    fn query(&self, table: TableId) -> Query {
        Query {
            table,
            scan: Scan::Range {
                namespace: NS_SESSION,
                start: self.start.clone(),
                end: Bytes::from_static(&[0xff]),
            },
        }
    }

    fn advance(&mut self, key: &Key) -> bool {
        if self.last.as_ref().is_some_and(|prev| key <= prev) {
            return false;
        }
        self.last = Some(key.clone());
        true
    }

    fn restart(&mut self) {
        self.cursor = None;
        if let Some(key) = &self.last {
            self.start = key.partition.key.clone();
        }
    }
}

/// All discovery operations are restartable; dropping a page also drops its
/// JoinSet. The SQL decision and any incomplete KV claim survive shutdown.
fn supervised(
    mut shutdown: watch::Receiver<bool>,
    task: impl Future<Output = ()> + Send + 'static,
) -> JoinHandle<()> {
    tokio::spawn(async move {
        tokio::select! {
            biased;
            _ = shutdown.wait_for(|done| *done) => {}
            _ = task => {}
        }
    })
}

async fn join_worker(workers: &mut JoinSet<()>) {
    if let Some(Err(e)) = workers.join_next().await {
        warn!("MQTT Will worker stopped; will rescan: {e}");
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use broker_kv::{Partition, PartitionId, RangePartition};
    use object_store::memory::InMemory;
    use partition_server::PartitionStore;
    use slatedb_wal::slatedb::{Db, config::Settings};

    #[test]
    fn serving_brokers_make_progress_without_an_mqtt_controller() {
        // Broker 1 is Kafka-only or redirect-only; neither 2 nor 3 receives
        // controller status, but each still gets an independent bounded turn.
        for (cadence, period) in [(Cadence::WORK, 4), (Cadence::OWNERS, 8)] {
            for first in 0..16 {
                let ticks = first..first + period;
                for id in [2, 3] {
                    assert_eq!(
                        ticks.clone().filter(|&t| cadence.due(t, false, id)).count(),
                        1
                    );
                }
                assert!(
                    ticks
                        .clone()
                        .all(|t| !cadence.due(t, false, 2) || !cadence.due(t, false, 3))
                );
            }
        }
        assert!((0..16).all(|t| Cadence::WORK.due(t, true, 2)));
    }

    #[test]
    fn retry_jitter_is_bounded_even_after_counter_saturation() {
        let mut previous = 0;
        for count in [0, 1, 2, 3, 4, 5, u32::MAX] {
            let delay = retry_delay_ms(count, Uuid::from_u128(99));
            assert!((250..5000).contains(&delay));
            assert!(delay >= previous);
            previous = delay;
        }
        assert_ne!(
            retry_delay_ms(1, Uuid::from_u128(1)),
            retry_delay_ms(1, Uuid::from_u128(2))
        );
    }

    #[tokio::test]
    async fn stale_cursor_revisits_incomplete_client_without_skipping_generations() {
        let table = TableId(1);
        let db = Db::builder("will-audit", Arc::new(InMemory::new()))
            .with_settings(Settings {
                compactor_options: None,
                garbage_collector_options: None,
                flush_interval: Some(Duration::from_millis(1)),
                ..Default::default()
            })
            .build()
            .await
            .unwrap();
        let kv = PartitionStore::from_db(
            db,
            RangePartition {
                id: PartitionId(1),
                table,
                lower: None,
                upper: None,
            },
        )
        .await
        .unwrap();
        let mut keys = Vec::new();
        for &kind in b"bp" {
            for id in [1, 2] {
                let mut row = vec![kind];
                row.extend_from_slice(Uuid::from_u128(id).as_bytes());
                let key = Key::new(table, NS_WILL, "client", row);
                kv.put(Uuid::new_v4(), key.clone(), Bytes::new())
                    .await
                    .unwrap();
                keys.push(key);
            }
        }
        let mut scan = AuditScan::default();
        let limit = PageLimit {
            items: 1,
            ..PageLimit::default()
        };
        let initial = scan.query(table);
        let page = kv.scan(initial.clone(), limit, None).await.unwrap();
        assert!(scan.advance(&page.rows[0].0));
        assert_eq!(scan.query(table), initial);
        kv.put(
            Uuid::new_v4(),
            keys[0].clone(),
            Bytes::from_static(b"changed"),
        )
        .await
        .unwrap();
        assert!(matches!(
            kv.scan(initial, limit, page.next).await,
            Err(broker_kv::Error::StaleCursor { .. })
        ));
        scan.restart();
        assert_eq!(scan.start.as_ref(), b"client");
        let mut remaining = Vec::new();
        loop {
            let page = kv
                .scan(scan.query(table), limit, scan.cursor.take())
                .await
                .unwrap();
            for (key, _) in page.rows {
                if scan.advance(&key) {
                    remaining.push(key);
                }
            }
            scan.cursor = page.next;
            if scan.cursor.is_none() {
                break;
            }
        }
        assert_eq!(remaining, keys[1..]);
    }
}
