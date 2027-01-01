use std::sync::Arc;
use std::sync::atomic::Ordering;
use std::time::Duration;

use broker_core::errors::BrokerError;
use log::warn;
use tokio::task::JoinSet;
use tokio::time;

use crate::client_hash::INDEX_SHARD_COUNT;
use crate::index_store::SHARD_SCAN_CONCURRENCY;
use crate::store::SessionLease;
use crate::will::PurgeWork;

use super::super::WillCoordinator;
use super::{
    Cadence, PAGE, PURGE_COALESCE_WINDOW, Schedule, TIMER_SCAN_CONCURRENCY, TIMER_SHARDS_PER_TICK,
    WORKERS_PER_STATE, join_worker, next_fallback_shards, retry_delay_ms,
};

#[derive(Default, Clone)]
struct ExpiryShardPage {
    cutoff: u64,
    after: Option<(u64, String)>,
}

impl WillCoordinator {
    pub(super) async fn expire_sessions(self: Arc<Self>) {
        let mut schedule = Schedule::new(Cadence::WORK_FALLBACK);
        let mut pages = vec![ExpiryShardPage::default(); INDEX_SHARD_COUNT as usize];
        let mut next_shard: u8 = 11 % INDEX_SHARD_COUNT;
        loop {
            let from_deadline = tokio::select! {
                _ = schedule.wait(&self) => false,
                _ = self.background.expiry.wait_until_due() => true,
            };
            if !self.ctx.registry.is_registered_alive() {
                pages.fill_with(ExpiryShardPage::default);
                next_shard = 11 % INDEX_SHARD_COUNT;
                self.background.expiry.clear();
                continue;
            }
            let now = match self.store.will_now_ms().await {
                Ok(t) => t,
                Err(e) => {
                    warn!("failed to read MQTT session expiry clock: {e}");
                    time::sleep(Duration::from_millis(50)).await;
                    continue;
                }
            };

            let (shards, concurrency) = if from_deadline {
                let due = self.background.expiry.take_due_shards(now);
                if due.is_empty() {
                    // Minor local vs. cluster wall-clock skew; wait briefly without scanning.
                    time::sleep(Duration::from_millis(25)).await;
                    continue;
                }
                (due, SHARD_SCAN_CONCURRENCY)
            } else {
                (
                    next_fallback_shards(&mut next_shard, TIMER_SHARDS_PER_TICK),
                    TIMER_SCAN_CONCURRENCY,
                )
            };

            let mut idx = 0usize;
            let mut sessions: Vec<(String, SessionLease)> = Vec::new();

            while idx < shards.len() && sessions.len() < PAGE as usize {
                let remaining = (PAGE as usize) - sessions.len();
                let wave_len = (shards.len() - idx).min(concurrency.max(1));
                let per_shard_limit = (remaining.div_ceil(wave_len).max(16).min(remaining)) as u32;

                let mut wave_set = JoinSet::new();
                for &shard in &shards[idx..idx + wave_len] {
                    let page = &mut pages[shard as usize];
                    if page.after.is_none() {
                        page.cutoff = now;
                    }
                    let cutoff = page.cutoff;
                    let after = page.after.clone();
                    let store = self.store.clone();
                    wave_set.spawn(async move {
                        let res = store
                            .list_expired_sessions_in_shard(
                                shard,
                                cutoff,
                                after.as_ref().map(|(ms, id)| (*ms, id.as_str())),
                                per_shard_limit,
                            )
                            .await;
                        (shard, per_shard_limit, res)
                    });
                }
                idx += wave_len;

                let mut wave_unavailable = 0usize;
                while let Some(joined) = wave_set.join_next().await {
                    match joined {
                        Ok((shard, limit, Ok(rows))) => {
                            let has_more = rows.len() == limit as usize;
                            pages[shard as usize].after = if has_more {
                                rows.last().and_then(|(id, lease)| {
                                    Some((lease.expires_at_ms?, id.clone()))
                                })
                            } else {
                                None
                            };
                            if has_more {
                                self.background.expiry.arm_shard(shard, now);
                            }
                            sessions.extend(rows);
                        }
                        Ok((shard, _, Err(e))) => {
                            if matches!(
                                e,
                                BrokerError::Partition {
                                    source: partition_client::Error::Unavailable { .. },
                                    ..
                                }
                            ) {
                                wave_unavailable += 1;
                            }
                            warn!("failed to list expired MQTT sessions on shard {shard:02x}: {e}");
                        }
                        Err(e) => warn!("MQTT session expiry shard scan task failed: {e}"),
                    }
                }
                if wave_unavailable == wave_len {
                    break;
                }
            }

            if idx < shards.len() {
                for &shard in &shards[idx..] {
                    self.background.expiry.arm_shard(shard, now);
                }
            }

            for (client_id, lease) in sessions {
                match self.store.expire_session(&client_id, &lease).await {
                    Ok(Some(_)) => {
                        self.notify_ready(&client_id);
                        self.notify_purge(&client_id);
                    }
                    Ok(None) => self.notify_purge(&client_id),
                    Err(e) => warn!("MQTT session expiry failed: {e}"),
                }
            }
        }
    }

    pub(super) async fn purge_generations(self: Arc<Self>) {
        let mut schedule = Schedule::new(Cadence::CLEANUP_FALLBACK);
        let mut next_shard: u8 = 17 % INDEX_SHARD_COUNT;
        loop {
            let from_event = tokio::select! {
                _ = schedule.wait(&self) => false,
                _ = self.background.purge.wait_dirty() => true,
            };
            if !self.ctx.registry.is_registered_alive() {
                next_shard = 17 % INDEX_SHARD_COUNT;
                continue;
            }
            let (shards, concurrency) = if from_event {
                // Merge bursts of disconnects/takeovers on the same shard into one batched scan.
                time::sleep(PURGE_COALESCE_WINDOW).await;
                (self.background.purge.take_shards(), SHARD_SCAN_CONCURRENCY)
            } else {
                (
                    next_fallback_shards(&mut next_shard, TIMER_SHARDS_PER_TICK),
                    TIMER_SCAN_CONCURRENCY,
                )
            };
            if shards.is_empty() {
                continue;
            }
            if let Err(e) = self.sweep_due_purges_in_shards(&shards, concurrency).await {
                warn!("MQTT generation purge sweep failed: {e}");
            }
        }
    }

    /// Run one bounded page of dead-generation KV child purges across all shards.
    pub async fn sweep_due_purges(self: &Arc<Self>) -> Result<(), BrokerError> {
        let all_shards: Vec<u8> = (0..INDEX_SHARD_COUNT).collect();
        self.sweep_due_purges_in_shards(&all_shards, SHARD_SCAN_CONCURRENCY)
            .await
    }

    async fn sweep_due_purges_in_shards(
        self: &Arc<Self>,
        shards: &[u8],
        concurrency: usize,
    ) -> Result<(), BrokerError> {
        if !self.serves_wills() || shards.is_empty() {
            return Ok(());
        }
        let now = self.store.will_now_ms().await?;
        let mut idx = 0usize;
        let mut rows: Vec<PurgeWork> = Vec::new();

        while idx < shards.len() && rows.len() < PAGE as usize {
            let remaining = (PAGE as usize) - rows.len();
            let wave_len = (shards.len() - idx).min(concurrency.max(1));
            let per_shard_limit = (remaining.div_ceil(wave_len).max(16).min(remaining)) as u32;

            let mut wave_set = JoinSet::new();
            for &shard in &shards[idx..idx + wave_len] {
                let store = self.store.clone();
                wave_set.spawn(async move {
                    let res = store
                        .list_due_purge_work_in_shard(shard, now, None, per_shard_limit)
                        .await;
                    (shard, per_shard_limit, res)
                });
            }
            idx += wave_len;

            let mut wave_unavailable = 0usize;
            while let Some(joined) = wave_set.join_next().await {
                match joined {
                    Ok((shard, limit, Ok(shard_rows))) => {
                        if shard_rows.len() == limit as usize {
                            self.background.purge.rearm_shard(shard);
                        }
                        rows.extend(shard_rows);
                    }
                    Ok((shard, _, Err(e))) => {
                        if matches!(
                            e,
                            BrokerError::Partition {
                                source: partition_client::Error::Unavailable { .. },
                                ..
                            }
                        ) {
                            wave_unavailable += 1;
                        }
                        warn!("MQTT purge discovery failed on shard {shard:02x}: {e}");
                    }
                    Err(e) => warn!("MQTT purge shard scan task failed: {e}"),
                }
            }
            if wave_unavailable == wave_len {
                break;
            }
        }

        if idx < shards.len() {
            for &shard in &shards[idx..] {
                self.background.purge.rearm_shard(shard);
            }
        }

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
