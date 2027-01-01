use std::sync::Arc;
use std::sync::atomic::Ordering;
use std::time::Duration;

use broker_core::errors::BrokerError;
use log::warn;
use tokio::sync::{mpsc, oneshot};
use tokio::task::JoinSet;
use tokio::time;

use crate::client_hash::INDEX_SHARD_COUNT;
use crate::index_store::SHARD_SCAN_CONCURRENCY;
use crate::session_store::WillDecision;
use crate::store::{DisconnectOutcome, PendingClose};

use super::super::{ABORTED_TOMBSTONE_GRACE_MS, WillCoordinator, WillWork, WorkState};
use super::{
    CLEANUP_COALESCE_WINDOW, Cadence, CloseRequest, PAGE, Schedule, TIMER_SCAN_CONCURRENCY,
    TIMER_SHARDS_PER_TICK, WORKERS_PER_STATE, WakePage, join_worker, next_fallback_shards,
    retry_delay_ms,
};

const RETRY_CLOSE_WORKERS: usize = 32;

impl WillCoordinator {
    /// Return true once the worker confirms a commit or a superseding lease.
    /// The connection task keeps the decision for local drain on worker shutdown.
    pub(crate) async fn retry_close(&self, close: &PendingClose) -> bool {
        let Some(queue) = self.background.closes.get() else {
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

    pub(super) async fn retry_closes(self: Arc<Self>, mut requests: mpsc::Receiver<CloseRequest>) {
        // Bounded concurrent retry workers run on every MQTT broker so synchronized
        // socket teardown bursts do not serialize behind a single task.
        let mut workers = JoinSet::new();
        while let Some((close, ack)) = requests.recv().await {
            if workers.len() >= RETRY_CLOSE_WORKERS {
                join_worker(&mut workers).await;
            }
            let me = self.clone();
            workers.spawn(async move {
                me.ctx
                    .metrics
                    .mqtt_will_close_retries_total
                    .fetch_add(1, Ordering::Relaxed);
                let result = me.store.disconnect_session(&close).await;
                if let Ok(DisconnectOutcome::Updated {
                    ready_will_id,
                    purge_enqueued,
                    cleanup_will,
                    waiting_due_at_ms,
                    session_expires_at_ms,
                }) = result
                {
                    me.record_disconnect_hints(
                        &close.client_id,
                        purge_enqueued,
                        cleanup_will,
                        waiting_due_at_ms,
                        session_expires_at_ms,
                    );
                    if ready_will_id.is_some() {
                        me.notify_ready(&close.client_id);
                    }
                }
                if let Err(e) = &result {
                    warn!("retrying MQTT session close: {e}");
                }
                // Ready work is durable. Do not block other close decisions on
                // publication, or start a second dispatcher during shutdown.
                let _ = ack.send(result.is_ok());
            });
        }
        while !workers.is_empty() {
            join_worker(&mut workers).await;
        }
    }

    pub(super) async fn sweep_loop(self: Arc<Self>, state: WorkState) {
        let cadence = match state {
            WorkState::Cleanup => Cadence::CLEANUP_FALLBACK,
            WorkState::Staging | WorkState::Waiting | WorkState::Ready | WorkState::Armed => {
                Cadence::WORK_FALLBACK
            }
        };
        let mut schedule = Schedule::new(cadence);
        let mut pages = vec![WakePage::default(); INDEX_SHARD_COUNT as usize];
        let mut next_shard: u8 = (state as u8 * 7) % INDEX_SHARD_COUNT;
        loop {
            enum Trigger {
                Fallback,
                DirtyReady,
                DirtyCleanup,
                DirtyStaging,
                DueWaiting,
            }
            let trigger = tokio::select! {
                _ = schedule.wait(&self) => Trigger::Fallback,
                _ = self.background.ready.wait_dirty(), if state == WorkState::Ready => {
                    Trigger::DirtyReady
                }
                _ = self.background.cleanup.wait_dirty(), if state == WorkState::Cleanup => {
                    Trigger::DirtyCleanup
                }
                _ = self.background.staging.wait_dirty(), if state == WorkState::Staging => {
                    Trigger::DirtyStaging
                }
                _ = self.background.waiting.wait_until_due(), if state == WorkState::Waiting => {
                    Trigger::DueWaiting
                }
            };
            if !self.ctx.registry.is_registered_alive() {
                pages.fill_with(WakePage::default);
                next_shard = (state as u8 * 7) % INDEX_SHARD_COUNT;
                if state == WorkState::Waiting {
                    self.background.waiting.clear();
                }
                continue;
            }
            let (shards, concurrency, now_override) = match trigger {
                Trigger::Fallback => (
                    next_fallback_shards(&mut next_shard, TIMER_SHARDS_PER_TICK),
                    TIMER_SCAN_CONCURRENCY,
                    None,
                ),
                Trigger::DirtyReady => (
                    self.background.ready.take_shards(),
                    SHARD_SCAN_CONCURRENCY,
                    None,
                ),
                Trigger::DirtyCleanup => {
                    // Merge rapid Cleanup events on the same shard into one batched scan.
                    time::sleep(CLEANUP_COALESCE_WINDOW).await;
                    (
                        self.background.cleanup.take_shards(),
                        SHARD_SCAN_CONCURRENCY,
                        None,
                    )
                }
                Trigger::DirtyStaging => (
                    self.background.staging.take_shards(),
                    SHARD_SCAN_CONCURRENCY,
                    None,
                ),
                Trigger::DueWaiting => {
                    let now = match self.store.will_now_ms().await {
                        Ok(t) => t,
                        Err(e) => {
                            warn!("MQTT Will Waiting clock read failed: {e}");
                            time::sleep(Duration::from_millis(50)).await;
                            continue;
                        }
                    };
                    let due = self.background.waiting.take_due_shards(now);
                    if due.is_empty() {
                        // Minor local vs. cluster wall-clock skew; wait briefly without scanning.
                        time::sleep(Duration::from_millis(25)).await;
                        continue;
                    }
                    (due, SHARD_SCAN_CONCURRENCY, Some(now))
                }
            };
            if shards.is_empty() {
                continue;
            }
            if let Err(e) = self
                .sweep_shard_list(state, &mut pages, &shards, concurrency, now_override)
                .await
            {
                warn!("MQTT Will {state:?} discovery failed: {e}");
            }
        }
    }

    /// Run a bounded pass across all shards without relying on an expiry event or timer tick.
    pub async fn sweep_due_wills(self: &Arc<Self>) {
        if !self.serves_wills() {
            return;
        }
        let all_shards: Vec<u8> = (0..INDEX_SHARD_COUNT).collect();
        for state in [
            WorkState::Staging,
            WorkState::Waiting,
            WorkState::Ready,
            WorkState::Cleanup,
        ] {
            let mut pages = vec![WakePage::default(); INDEX_SHARD_COUNT as usize];
            if let Err(e) = self
                .sweep_shard_list(state, &mut pages, &all_shards, SHARD_SCAN_CONCURRENCY, None)
                .await
            {
                warn!("MQTT Will {state:?} discovery failed: {e}");
            }
        }
    }

    async fn sweep_shard_list(
        self: &Arc<Self>,
        state: WorkState,
        pages: &mut [WakePage],
        shards: &[u8],
        concurrency: usize,
        now_override: Option<u64>,
    ) -> Result<(), BrokerError> {
        let now = match now_override {
            Some(t) => t,
            None => self.store.will_now_ms().await?,
        };
        let mut idx = 0usize;
        let mut collected: Vec<WillWork> = Vec::new();

        while idx < shards.len() && collected.len() < PAGE as usize {
            let remaining = (PAGE as usize) - collected.len();
            let wave_len = (shards.len() - idx).min(concurrency.max(1));
            let per_shard_limit = (remaining.div_ceil(wave_len).max(16).min(remaining)) as u32;

            let mut wave_set = JoinSet::new();
            for &shard in &shards[idx..idx + wave_len] {
                let page = &mut pages[shard as usize];
                if page.after.is_none() {
                    page.cutoff = now;
                }
                let cutoff = page.cutoff;
                let after = page.after;
                let store = self.store.clone();
                wave_set.spawn(async move {
                    let res = store
                        .list_will_work_in_shard(shard, state, cutoff, after, per_shard_limit)
                        .await;
                    (shard, res)
                });
            }
            idx += wave_len;

            let mut wave_unavailable = 0usize;
            while let Some(joined) = wave_set.join_next().await {
                match joined {
                    Ok((shard, Ok(page))) => {
                        let has_more = page.next.is_some();
                        pages[shard as usize].after = page.next;
                        if has_more {
                            match state {
                                WorkState::Ready => self.background.ready.rearm_shard(shard),
                                WorkState::Cleanup => self.background.cleanup.rearm_shard(shard),
                                WorkState::Staging => self.background.staging.rearm_shard(shard),
                                WorkState::Waiting => self.background.waiting.arm_shard(shard, now),
                                WorkState::Armed => {}
                            }
                        }
                        collected.extend(page.rows);
                    }
                    Ok((shard, Err(e))) => {
                        if matches!(
                            e,
                            BrokerError::Partition {
                                source: partition_client::Error::Unavailable { .. },
                                ..
                            }
                        ) {
                            wave_unavailable += 1;
                        }
                        // Preserve this shard's cursor and continue sweeping healthy shards.
                        warn!("MQTT Will {state:?} shard {shard:02x} discovery failed: {e}");
                    }
                    Err(e) => warn!("MQTT Will {state:?} shard scan task failed: {e}"),
                }
            }
            if wave_unavailable == wave_len {
                break;
            }
        }

        // If the global page cap stopped us mid-list, re-arm unvisited event shards.
        if idx < shards.len() {
            for &shard in &shards[idx..] {
                match state {
                    WorkState::Ready => self.background.ready.rearm_shard(shard),
                    WorkState::Cleanup => self.background.cleanup.rearm_shard(shard),
                    WorkState::Staging => self.background.staging.rearm_shard(shard),
                    WorkState::Waiting => self.background.waiting.arm_shard(shard, now),
                    WorkState::Armed => {}
                }
            }
        }

        let mut workers = JoinSet::new();
        for work in collected {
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
                    self.notify_cleanup(&work.client_id);
                    self.ctx
                        .metrics
                        .mqtt_will_staging_timeouts_total
                        .fetch_add(1, Ordering::Relaxed);
                }
            }
            WorkState::Waiting => {
                if self.store.promote_waiting_will(work).await? {
                    self.notify_ready(&work.client_id);
                }
            }
            WorkState::Ready => self.dispatch(&work.client_id, work.will_id).await?,
            WorkState::Cleanup => {
                self.wills.cleanup(&work.client_id, work.will_id).await?;
                #[cfg(feature = "fault-injection")]
                if self
                    .background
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
                            // by `audit_sessions`), while removing the `NS_INDEX` work row immediately.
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
}
