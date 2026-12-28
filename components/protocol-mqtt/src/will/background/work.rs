use std::sync::Arc;
use std::sync::atomic::Ordering;
use std::time::Duration;

use broker_core::errors::BrokerError;
use log::warn;
use tokio::sync::{mpsc, oneshot};
use tokio::task::JoinSet;
use tokio::time;

use super::super::{ABORTED_TOMBSTONE_GRACE_MS, WillCoordinator, WillWork, WorkState};
use super::{
    Cadence, CloseRequest, PAGE, Schedule, WORKERS_PER_STATE, WakePage, join_worker, retry_delay_ms,
};
use crate::session_store::WillDecision;
use crate::store::{DisconnectOutcome, PendingClose};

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
                self.background.ready.notify_one();
            }
            if let Err(e) = &result {
                warn!("retrying MQTT session close: {e}");
            }
            // Ready work is durable. Do not block other close decisions on
            // publication, or start a second dispatcher during shutdown.
            let _ = ack.send(result.is_ok());
        }
    }

    pub(super) async fn sweep_loop(self: Arc<Self>, state: WorkState) {
        let mut schedule = Schedule::new(Cadence::WORK);
        let mut page = WakePage::default();
        loop {
            tokio::select! {
                _ = schedule.wait(&self) => {}
                _ = self.background.ready.notified(), if state == WorkState::Ready => {}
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
                    self.background.ready.notify_one();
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
