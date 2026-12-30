use std::collections::HashSet;
use std::sync::Arc;
use std::sync::atomic::Ordering;

use broker_core::errors::BrokerError;
use log::{info, warn};
use tokio::sync::broadcast;
use tokio::time;

use crate::client_hash::INDEX_SHARD_COUNT;

use super::super::WillCoordinator;
use super::{Cadence, OWNER_FAST_RETRY_DELAY, OwnerPage, PAGE, Schedule};

impl WillCoordinator {
    pub(super) async fn reconcile_owners(self: Arc<Self>) {
        let mut events = self.ctx.registry.subscribe_expired();
        let mut schedule = Schedule::new(Cadence::OWNERS);
        let mut page = OwnerPage::default();
        let mut fast_retry = false;
        loop {
            let event = tokio::select! {
                _ = schedule.wait(&self), if !fast_retry => None,
                _ = time::sleep(OWNER_FAST_RETRY_DELAY), if fast_retry => {
                    fast_retry = false;
                    None
                }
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
            } else {
                match self.sweep_owners(&mut page).await {
                    Ok(()) => {
                        fast_retry = page.sessions.is_some();
                    }
                    Err(e) => {
                        warn!("MQTT session owner discovery failed: {e}");
                        fast_retry = self.ctx.registry.is_registered_alive();
                    }
                }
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
                let res = self
                    .recover_owner_page(broker, incarnation, None, "membership scan")
                    .await;
                let at_end_of_short_list =
                    owners.len() < PAGE as usize && page.after.as_ref() == owners.last();
                match res {
                    Ok(next) => {
                        page.sessions = next;
                        if page.sessions.is_none() && at_end_of_short_list {
                            page.after = None;
                        }
                        return Ok(());
                    }
                    Err(e) => {
                        if at_end_of_short_list {
                            page.after = None;
                        }
                        return Err(e);
                    }
                }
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
        cursor: Option<(u8, Option<String>)>,
        source: &str,
    ) -> Result<Option<(u8, Option<String>)>, BrokerError> {
        // First confirmed loss is durable even when the process stops after
        // fencing, a page fails, or subsequent incarnations replace this one.
        let Some(closed_at) = self.ctx.registry.confirm_dead(broker, incarnation).await? else {
            return Ok(None);
        };

        let (start_shard, mut shard_cursor) = cursor.unwrap_or((0, None));
        let mut processed = 0u32;
        let mut next_cursor: Option<(u8, Option<String>)> = None;
        let mut last_shard_err: Option<BrokerError> = None;

        for shard in start_shard..INDEX_SHARD_COUNT {
            if processed >= PAGE {
                next_cursor = Some((shard, None));
                break;
            }
            let rem = PAGE - processed;
            let mut shard_finished_sessions = false;
            match self
                .store
                .list_connected_sessions_by_broker_in_shard(
                    shard,
                    broker,
                    incarnation,
                    shard_cursor.as_deref(),
                    rem,
                )
                .await
            {
                Ok(rows) => {
                    shard_cursor = None;
                    let fetched = rows.len() as u32;
                    for (client, lease) in &rows {
                        match self
                            .store
                            .recover_orphaned_session(client, lease, closed_at)
                            .await
                        {
                            Ok(Some(outcome)) => {
                                self.record_disconnect_hints(
                                    client,
                                    outcome.purge_enqueued,
                                    false,
                                    outcome.waiting_due_at_ms,
                                    outcome.session_expires_at_ms,
                                );
                                if outcome.ready_will_id.is_some() {
                                    self.notify_ready(client);
                                }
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
                                warn!(
                                    "MQTT owner {broker}/{incarnation} close failed; will rescan: {e}"
                                );
                            }
                        }
                    }
                    processed = processed.saturating_add(fetched);
                    if fetched == rem {
                        next_cursor = Some((shard, rows.last().map(|(id, _)| id.clone())));
                        break;
                    }
                    shard_finished_sessions = true;
                }
                Err(e) => {
                    warn!(
                        "MQTT owner {broker}/{incarnation} shard {shard:02x} session scan failed; continuing healthy shards: {e}"
                    );
                    shard_cursor = None;
                    last_shard_err = Some(e);
                }
            }

            // Sweep `Staging` Wills for this same shard (isolated under `OWNER_KIND_STAGING_WILL`)
            // so a broker that crashed between `NS_SESSION` commit and `NS_INDEX` sync recovers
            // immediately without 30-shard fan-out or shard-0 starvation.
            if shard_finished_sessions {
                let staging_rem = PAGE.saturating_sub(processed).max(1);
                match self
                    .store
                    .list_staging_wills_by_owner_in_shard(shard, broker, incarnation, staging_rem)
                    .await
                {
                    Ok(staging) if !staging.is_empty() => {
                        let now = self.store.will_now_ms().await?;
                        let count = staging.len() as u32;
                        for work in staging {
                            if let Some(live_lease) =
                                self.store.load_session(&work.client_id).await?
                                && live_lease.connected
                                && live_lease.broker_id == broker
                                && live_lease.incarnation_id == incarnation
                            {
                                match self
                                    .store
                                    .recover_orphaned_session(
                                        &work.client_id,
                                        &live_lease,
                                        closed_at,
                                    )
                                    .await
                                {
                                    Ok(Some(outcome)) => {
                                        self.record_disconnect_hints(
                                            &work.client_id,
                                            outcome.purge_enqueued,
                                            false,
                                            outcome.waiting_due_at_ms,
                                            outcome.session_expires_at_ms,
                                        );
                                        if outcome.ready_will_id.is_some() {
                                            self.notify_ready(&work.client_id);
                                        }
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
                                if matches!(
                                    self.store
                                        .fence_and_abort_will(&work.client_id, work.will_id, now)
                                        .await,
                                    Ok(true)
                                ) {
                                    self.notify_cleanup(&work.client_id);
                                }
                            }
                        }
                        processed = processed.saturating_add(count);
                        if count == staging_rem {
                            // More Staging Wills may remain in this shard; resume here next tick.
                            next_cursor = Some((shard, None));
                            break;
                        }
                    }
                    Ok(_) => {}
                    Err(e) => {
                        warn!(
                            "dead-owner Staging Will discovery failed for {broker}/{incarnation} shard {shard:02x}: {e}"
                        );
                        last_shard_err = Some(e);
                    }
                }
            }
        }

        if next_cursor.is_none()
            && let Some(err) = last_shard_err
        {
            return Err(err);
        }
        Ok(next_cursor)
    }
}
