//! Stateless Last Will & Testament (`WillCoordinator`) and offline Persistent Session GC.
//!
//! Guarantees crash-safe at-least-once Will delivery:
//! - `broker_mqtt_will` rows are deleted ONLY AFTER `PublishRouter::publish_mqtt` (and
//!   `RetainedStore` if `retain = true`) succeed, fenced by `session_epoch`.
//! - Expired offline sessions publish any pending unpublished Will before purging the session row
//!   (which cascades cleanly to child tables via `ON DELETE CASCADE`, MQTT 5.0 §3.1.3.2.2).
//! - Dead-broker orphan sweep recovers sessions with `connected = 1` owned by the dead broker.

use std::sync::Arc;
use std::sync::atomic::Ordering;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use broker_core::BrokerContext;
use broker_core::errors::BrokerError;
use broker_core::publish::MqttPublishInput;
use log::{debug, info, warn};
use tokio::sync::watch;
use tokio::task::JoinHandle;

use crate::retained::{ApplyIntentOutcome, RetainedStore};
use crate::store::{MqttStateStore, WILL_PUBLISH_LEASE_MS};

/// Coordinates Will message firing, delayed-Will timers, dead-broker orphan sweeps, and session expiry.
pub struct WillCoordinator {
    ctx: Arc<BrokerContext>,
    store: MqttStateStore,
    retained: Arc<RetainedStore>,
}

impl WillCoordinator {
    pub fn new(
        ctx: Arc<BrokerContext>,
        store: MqttStateStore,
        retained: Arc<RetainedStore>,
    ) -> Arc<Self> {
        Arc::new(Self {
            ctx,
            store,
            retained,
        })
    }

    pub fn spawn_background(
        self: &Arc<Self>,
        mut shutdown_rx: watch::Receiver<bool>,
    ) -> Vec<JoinHandle<()>> {
        let mut handles = Vec::with_capacity(2);

        let me = self.clone();
        let mut sd1 = shutdown_rx.clone();
        handles.push(tokio::spawn(async move {
            let mut ticker = tokio::time::interval(Duration::from_millis(250));
            ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
            loop {
                tokio::select! {
                    _ = ticker.tick() => {
                        if me.ctx.registry.is_controller() {
                            me.sweep_due_wills().await;
                            me.sweep_expired_sessions().await;
                        }
                    }
                    _ = sd1.changed() => {
                        if *sd1.borrow() {
                            break;
                        }
                    }
                }
            }
        }));

        let me2 = self.clone();
        handles.push(tokio::spawn(async move {
            let mut expired_rx = me2.ctx.registry.subscribe_expired();
            loop {
                tokio::select! {
                    res = expired_rx.recv() => {
                        if let Ok(ev) = res && me2.ctx.registry.is_controller() {
                            me2.sweep_dead_broker(ev.broker_id, ev.incarnation_id).await;
                        }
                    }
                    _ = shutdown_rx.changed() => {
                        if *shutdown_rx.borrow() {
                            break;
                        }
                    }
                }
            }
        }));

        handles
    }

    /// Publish a Will message if `client_id` is still at `expected_epoch`, keeping the
    /// `broker_mqtt_will` row intact until `publish_mqtt` (and `retained` if set) succeed so
    /// transient failures are safely retried.
    pub async fn fire_will_if_epoch_matches(
        &self,
        client_id: &str,
        expected_epoch: u64,
    ) -> Result<bool, BrokerError> {
        let Some(lease) = self.store.load_session(client_id).await? else {
            return Ok(false);
        };
        if lease.session_epoch != expected_epoch {
            return Ok(false);
        }

        let Some(will) = self.store.load_will(client_id).await? else {
            return Ok(false);
        };
        if will.session_epoch != expected_epoch {
            return Ok(false);
        }

        // 1. If this Will is retained, persist a durable `RetainedIntent` (op_id, publish_ms,
        //    observed_rev) BEFORE publishing so retries after a crash or lost reply reuse the same
        //    operation identity and never overwrite a newer retained value or resurrect a deletion.
        let mut intent = will.retain_intent;
        let is_retry = intent.is_some();
        let mut publish_ms = intent.map(|i| i.timestamp_ms).unwrap_or_else(unix_now_ms);
        if will.meta.retain && intent.is_none() {
            let fresh = self
                .retained
                .prepare_intent(&will.topic, publish_ms)
                .await?;
            let persisted = self
                .store
                .persist_will_retain_intent(client_id, expected_epoch, fresh, false)
                .await?;
            if persisted {
                intent = Some(fresh);
            } else {
                // Another sweeper may have persisted an intent concurrently or epoch moved on.
                let Some(reloaded) = self.store.load_will(client_id).await? else {
                    return Ok(false);
                };
                if reloaded.session_epoch != expected_epoch {
                    return Ok(false);
                }
                if let Some(existing) = reloaded.retain_intent {
                    publish_ms = existing.timestamp_ms;
                    intent = Some(existing);
                } else {
                    return Ok(false);
                }
            }
        }

        // Compute Will Message Expiry Interval from Will publish time (MQTT 5.0 §3.1.3.2.4),
        // deterministic across retries when `publish_ms` was persisted.
        let mut publish_meta = will.meta.clone();
        if let Some(secs) = will.message_expiry_secs {
            publish_meta.expiry_at_ms =
                Some(publish_ms.saturating_add((secs as u64).saturating_mul(1000)));
        }

        // 2. Publish to message stream if not already marked published on a prior attempt.
        if !will.published {
            self.ctx
                .publish_router
                .publish_mqtt(MqttPublishInput {
                    topic: will.topic.clone(),
                    payload: will.payload.clone(),
                    meta: publish_meta.clone(),
                })
                .await?;
            let _ = self
                .store
                .mark_will_published(client_id, expected_epoch)
                .await;
        }

        // 3. Apply durable retained intent (bounded CAS retry only on fresh first-attempt races;
        //    crash/timeout retries reconcile `Superseded` without overwriting newer retained state).
        if publish_meta.retain {
            let mut current = intent.expect("retained Will intent prepared");
            for attempt in 0..8 {
                match self
                    .retained
                    .apply_intent(
                        &will.topic,
                        will.payload.clone(),
                        publish_meta.clone(),
                        &current,
                    )
                    .await?
                {
                    ApplyIntentOutcome::Applied(_) => break,
                    ApplyIntentOutcome::Superseded if is_retry || attempt == 7 => break,
                    ApplyIntentOutcome::Superseded => {
                        let next = self
                            .retained
                            .prepare_intent(&will.topic, publish_ms)
                            .await?;
                        if !self
                            .store
                            .persist_will_retain_intent(client_id, expected_epoch, next, true)
                            .await?
                        {
                            return Ok(false);
                        }
                        current = next;
                    }
                }
            }
        }

        // 4. Fenced delete verifying epoch match so a racing reconnect's new Will is never deleted.
        let _ = self
            .store
            .delete_will_if_epoch(client_id, expected_epoch)
            .await?;
        self.ctx
            .metrics
            .mqtt_wills_fired_total
            .fetch_add(1, Ordering::Relaxed);
        Ok(true)
    }

    /// Trigger dead-broker orphan sweep for `(dead_broker_id, dead_incarnation)`.
    ///
    /// Retries any clients that hit transient SQL/lock errors until recovery commits or the
    /// locked row confirms the session is no longer owned by the dead incarnation (MQTT-011).
    pub async fn sweep_dead_broker(&self, dead_broker_id: i32, dead_incarnation: u64) {
        let mut pending = match self
            .store
            .list_connected_sessions_by_broker(dead_broker_id, dead_incarnation)
            .await
        {
            Ok(ids) if !ids.is_empty() => ids,
            Ok(_) => return,
            Err(e) => {
                warn!(
                    "failed to list orphaned MQTT sessions for dead broker={} incarnation={}: {e}",
                    dead_broker_id, dead_incarnation
                );
                return;
            }
        };
        info!(
            "sweeping {} orphaned MQTT session(s) from dead broker={} incarnation={}",
            pending.len(),
            dead_broker_id,
            dead_incarnation
        );
        const MAX_SWEEP_PASSES: usize = 8;
        for pass in 0..MAX_SWEEP_PASSES {
            if pending.is_empty() {
                break;
            }
            let now_ms = unix_now_ms();
            let mut failed = Vec::new();
            for client_id in pending {
                match self
                    .store
                    .recover_orphaned_session(&client_id, dead_broker_id, dead_incarnation, now_ms)
                    .await
                {
                    Ok(Some(outcome)) if outcome.fire_will_immediately => {
                        if let Err(e) = self
                            .fire_will_if_epoch_matches(&client_id, outcome.session_epoch)
                            .await
                        {
                            warn!(
                                "immediate orphan will fire for '{client_id}' failed (will retry via due sweep): {e}"
                            );
                        }
                    }
                    Ok(_) => {}
                    Err(e) => {
                        warn!(
                            "failed to recover orphaned MQTT session '{client_id}' (pass {}): {e}",
                            pass + 1
                        );
                        failed.push(client_id);
                    }
                }
            }
            pending = failed;
            if !pending.is_empty() && pass + 1 < MAX_SWEEP_PASSES {
                let backoff_ms = 50u64 * (1u64 << pass.min(4));
                tokio::time::sleep(Duration::from_millis(backoff_ms)).await;
            }
        }
        if !pending.is_empty() {
            warn!(
                "{} orphaned MQTT session(s) from dead broker={} incarnation={} still unrecovered after {} passes",
                pending.len(),
                dead_broker_id,
                dead_incarnation,
                MAX_SWEEP_PASSES
            );
        }
    }

    pub async fn sweep_due_wills(&self) {
        let now_ms = unix_now_ms();
        let Ok(due) = self.store.list_due_wills(now_ms, 256).await else {
            return;
        };
        for (client_id, expected_epoch) in due {
            // Atomically claim a retry lease before publishing so overlapping sweepers never
            // double-publish the same Will.
            if !self
                .store
                .claim_due_will(&client_id, expected_epoch, now_ms, WILL_PUBLISH_LEASE_MS)
                .await
                .unwrap_or(false)
            {
                continue;
            }
            match self
                .fire_will_if_epoch_matches(&client_id, expected_epoch)
                .await
            {
                Ok(false) => {
                    // Stale epoch (session already moved on); remove stale row if still matching.
                    let _ = self
                        .store
                        .delete_will_if_epoch(&client_id, expected_epoch)
                        .await;
                }
                Ok(true) => {}
                Err(e) => {
                    warn!("will fire for '{client_id}' failed (will retry): {e}");
                }
            }
        }
    }

    async fn sweep_expired_sessions(&self) {
        let now_ms = unix_now_ms();
        let Ok(expired) = self.store.list_expired_sessions(now_ms, 256).await else {
            return;
        };
        for (client_id, expected_epoch) in expired {
            // MQTT 5.0 §3.1.3.2.2: publish any pending Will at session expiry before GC!
            if let Err(e) = self
                .fire_will_if_epoch_matches(&client_id, expected_epoch)
                .await
            {
                warn!("session expiry will fire for '{client_id}' failed (deferring GC): {e}");
                continue;
            }
            debug!(
                "garbage-collecting expired MQTT session '{client_id}' (epoch={expected_epoch})"
            );
            let _ = self
                .store
                .delete_disconnected_session_if_epoch(&client_id, expected_epoch)
                .await;
        }
    }
}

fn unix_now_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis() as u64
}
