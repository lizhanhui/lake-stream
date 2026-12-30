use std::sync::Arc;
use std::sync::atomic::Ordering;

use broker_core::errors::BrokerError;
use log::warn;
use tokio::task::JoinSet;

use crate::client_hash::INDEX_SHARD_COUNT;
use crate::index_store::SHARD_SCAN_CONCURRENCY;
use crate::store::SessionLease;
use crate::will::PurgeWork;

use super::super::WillCoordinator;
use super::{
    Cadence, PAGE, Schedule, TIMER_SCAN_CONCURRENCY, TIMER_SHARDS_PER_TICK, WORKERS_PER_STATE,
    join_worker, retry_delay_ms,
};

#[derive(Default, Clone)]
struct ExpiryShardPage {
    cutoff: u64,
    after: Option<(u64, String)>,
}

impl WillCoordinator {
    pub(super) async fn expire_sessions(self: Arc<Self>) {
        let mut schedule = Schedule::new(Cadence::WORK);
        let mut pages = vec![ExpiryShardPage::default(); INDEX_SHARD_COUNT as usize];
        let mut next_shard: u8 = 11 % INDEX_SHARD_COUNT;
        loop {
            schedule.wait(&self).await;
            let now = match self.store.will_now_ms().await {
                Ok(t) => t,
                Err(e) => {
                    warn!("failed to read MQTT session expiry clock: {e}");
                    continue;
                }
            };

            let total_shards = INDEX_SHARD_COUNT as usize;
            let budget = TIMER_SHARDS_PER_TICK.min(total_shards);
            let start = (next_shard as usize) % total_shards;
            let mut visited = 0usize;
            let mut sessions: Vec<(String, SessionLease)> = Vec::new();

            while visited < budget && sessions.len() < PAGE as usize {
                let remaining = (PAGE as usize) - sessions.len();
                let wave_len = (budget - visited).min(TIMER_SCAN_CONCURRENCY);
                let per_shard_limit = (remaining.div_ceil(wave_len).max(16).min(remaining)) as u32;

                let mut wave_set = JoinSet::new();
                for offset in 0..wave_len {
                    let shard = ((start + visited + offset) % total_shards) as u8;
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
                visited += wave_len;

                let mut wave_unavailable = 0usize;
                while let Some(joined) = wave_set.join_next().await {
                    match joined {
                        Ok((shard, limit, Ok(rows))) => {
                            pages[shard as usize].after = if rows.len() == limit as usize {
                                rows.last().and_then(|(id, lease)| {
                                    Some((lease.expires_at_ms?, id.clone()))
                                })
                            } else {
                                None
                            };
                            sessions.extend(rows);
                        }
                        Ok((shard, _, Err(e))) => {
                            if matches!(
                                e,
                                BrokerError::Partition {
                                    source: broker_kv::Error::Unavailable { .. },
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
            next_shard = ((start + visited) % total_shards) as u8;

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
        let mut schedule = Schedule::new(Cadence::CLEANUP);
        let mut next_shard: u8 = 17 % INDEX_SHARD_COUNT;
        loop {
            let notified = tokio::select! {
                _ = schedule.wait(&self) => false,
                _ = self.background.purge.notified() => true,
            };
            if !self.ctx.registry.is_registered_alive() {
                next_shard = 17 % INDEX_SHARD_COUNT;
                continue;
            }
            let (max_shards, concurrency) = if notified {
                (INDEX_SHARD_COUNT as usize, SHARD_SCAN_CONCURRENCY)
            } else {
                (TIMER_SHARDS_PER_TICK, TIMER_SCAN_CONCURRENCY)
            };
            if let Err(e) = self
                .sweep_due_purges_bounded(&mut next_shard, max_shards, concurrency)
                .await
            {
                warn!("MQTT generation purge sweep failed: {e}");
            }
        }
    }

    /// Run one bounded page of dead-generation KV child purges (`NS_INDEX` purge queue).
    pub async fn sweep_due_purges(self: &Arc<Self>) -> Result<(), BrokerError> {
        let mut start = 0u8;
        self.sweep_due_purges_bounded(
            &mut start,
            INDEX_SHARD_COUNT as usize,
            SHARD_SCAN_CONCURRENCY,
        )
        .await
    }

    async fn sweep_due_purges_bounded(
        self: &Arc<Self>,
        next_shard: &mut u8,
        max_shards: usize,
        concurrency: usize,
    ) -> Result<(), BrokerError> {
        if !self.serves_wills() {
            return Ok(());
        }
        let now = self.store.will_now_ms().await?;
        let total_shards = INDEX_SHARD_COUNT as usize;
        let budget = max_shards.min(total_shards);
        let start = (*next_shard as usize) % total_shards;
        let mut visited = 0usize;
        let mut rows: Vec<PurgeWork> = Vec::new();

        while visited < budget && rows.len() < PAGE as usize {
            let remaining = (PAGE as usize) - rows.len();
            let wave_len = (budget - visited).min(concurrency.max(1));
            let per_shard_limit = (remaining.div_ceil(wave_len).max(16).min(remaining)) as u32;

            let mut wave_set = JoinSet::new();
            for offset in 0..wave_len {
                let shard = ((start + visited + offset) % total_shards) as u8;
                let store = self.store.clone();
                wave_set.spawn(async move {
                    let res = store
                        .list_due_purge_work_in_shard(shard, now, None, per_shard_limit)
                        .await;
                    (shard, res)
                });
            }
            visited += wave_len;

            let mut wave_unavailable = 0usize;
            while let Some(joined) = wave_set.join_next().await {
                match joined {
                    Ok((_, Ok(shard_rows))) => rows.extend(shard_rows),
                    Ok((shard, Err(e))) => {
                        if matches!(
                            e,
                            BrokerError::Partition {
                                source: broker_kv::Error::Unavailable { .. },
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
        *next_shard = ((start + visited) % total_shards) as u8;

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
