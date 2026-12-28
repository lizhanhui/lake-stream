use std::sync::Arc;
use std::sync::atomic::Ordering;

use broker_core::errors::BrokerError;
use log::warn;
use tokio::task::JoinSet;

use super::super::WillCoordinator;
use super::{Cadence, PAGE, Schedule, WORKERS_PER_STATE, join_worker, retry_delay_ms};

impl WillCoordinator {
    pub(super) async fn expire_sessions(self: Arc<Self>) {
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
                        self.background.ready.notify_one();
                        self.background.purge.notify_one();
                    }
                    Ok(None) => self.background.purge.notify_one(),
                    Err(e) => warn!("MQTT session expiry failed: {e}"),
                }
            }
        }
    }

    pub(super) async fn purge_generations(self: Arc<Self>) {
        let mut schedule = Schedule::new(Cadence::WORK);
        loop {
            tokio::select! {
                _ = schedule.wait(&self) => {}
                _ = self.background.purge.notified() => {}
            }
            if !self.ctx.registry.is_registered_alive() {
                continue;
            }
            if let Err(e) = self.sweep_due_purges().await {
                warn!("MQTT generation purge sweep failed: {e}");
            }
        }
    }

    /// Run one bounded page of dead-generation KV child purges (`NS_INDEX` purge queue).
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
}
