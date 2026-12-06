//! Stateless Last Will & Testament (`WillCoordinator`) and offline Persistent Session GC.
//!
//! Guarantees crash-safe at-least-once Will delivery:
//! - `will/data/{client_id}`, `will/chunk/*`, and `will/due/*` are deleted ONLY AFTER
//!   `PublishRouter::publish_mqtt` (and `RetainedStore` if `retain = true`) succeed, fenced by
//!   `session_epoch`.
//! - Expired offline sessions publish any pending unpublished Will before purging session keys
//!   (MQTT 5.0 §3.1.3.2.2).
//! - Zero-heartbeat dead-broker orphan sweep recovers sessions from `sess/by_broker`.

use std::sync::Arc;
use std::sync::atomic::Ordering;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use broker_core::BrokerContext;
use broker_core::errors::BrokerError;
use broker_core::publish::MqttPublishInput;
use bytes::Bytes;
use kv_store::chunk::{delete_chunked_payload, load_chunked_payload};
use log::{debug, info, warn};
use tokio::sync::watch;
use tokio::task::JoinHandle;

use crate::keys::{MqttKeyspace, SessionLease, WillRecord};
use crate::retained::{RetainedStore, scan_all_prefix};

/// Coordinates Will message firing, delayed-Will timers, dead-broker orphan sweeps, and session expiry.
pub struct WillCoordinator {
    ctx: Arc<BrokerContext>,
    retained: Arc<RetainedStore>,
    ks: MqttKeyspace,
}

impl WillCoordinator {
    pub fn new(ctx: Arc<BrokerContext>, retained: Arc<RetainedStore>) -> Arc<Self> {
        let ks = MqttKeyspace::new(&ctx.config.cluster_id);
        Arc::new(Self { ctx, retained, ks })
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

    /// Publish a Will message if `client_id` is still at `expected_epoch`, keeping `will/data`
    /// and its chunks intact until `publish_mqtt` succeeds so failures are safely retried.
    pub async fn fire_will_if_epoch_matches(
        &self,
        client_id: &str,
        expected_epoch: u64,
    ) -> Result<bool, BrokerError> {
        let lease_key = self.ks.session_lease(client_id);
        let will_key = self.ks.will_data(client_id);

        let Some(lease_raw) = self.ctx.kv.get(&lease_key).await? else {
            return Ok(false);
        };
        let Some(lease) = SessionLease::decode(&lease_raw) else {
            return Ok(false);
        };
        if lease.session_epoch != expected_epoch {
            return Ok(false);
        }

        let Some(will_raw) = self.ctx.kv.get(&will_key).await? else {
            return Ok(false);
        };
        let Some(will) = WillRecord::decode(&will_raw) else {
            let _ = self.ctx.kv.delete(&will_key).await;
            return Ok(false);
        };
        if will.session_epoch != expected_epoch {
            return Ok(false);
        }

        // 1. Load payload and publish BEFORE deleting will/data or chunks (crash-safe at-least-once).
        let chunk_prefix = self.ks.will_chunk_prefix();
        let payload =
            load_chunked_payload(self.ctx.kv.as_ref(), &chunk_prefix, &will.payload_ref).await?;

        self.ctx
            .publish_router
            .publish_mqtt(MqttPublishInput {
                topic: will.topic.clone(),
                payload: payload.clone(),
                meta: will.meta.clone(),
            })
            .await?;

        if will.meta.retain {
            self.retained
                .put_or_delete(&will.topic, payload, will.meta.clone())
                .await?;
        }

        // 2. Fenced delete of `will/data/{client_id}` inside a transaction verifying epoch match.
        let mut deleted_will = false;
        for _attempt in 0..5 {
            let mut txn = self.ctx.kv.begin_txn().await?;
            let current_will = txn
                .get(&will_key)
                .await?
                .and_then(|raw| WillRecord::decode(&raw));
            let Some(cw) = current_will else {
                let _ = txn.rollback().await;
                break;
            };
            if cw.session_epoch != expected_epoch {
                let _ = txn.rollback().await;
                break;
            }
            txn.delete(&will_key).await?;
            match txn.commit().await {
                Ok(()) => {
                    deleted_will = true;
                    break;
                }
                Err(e) if e.is_conflict() => continue,
                Err(e) => return Err(e.into()),
            }
        }

        if deleted_will {
            let _ = delete_chunked_payload(self.ctx.kv.as_ref(), &chunk_prefix, &will.payload_ref)
                .await;
        }
        self.ctx
            .metrics
            .mqtt_wills_fired_total
            .fetch_add(1, Ordering::Relaxed);
        Ok(true)
    }

    /// Trigger dead-broker orphan sweep for `(dead_broker_id, dead_incarnation)`.
    pub async fn sweep_dead_broker(&self, dead_broker_id: i32, dead_incarnation: u64) {
        let prefix = self
            .ks
            .session_by_broker_prefix(dead_broker_id, dead_incarnation);
        let Ok(pairs) = scan_all_prefix(self.ctx.kv.as_ref(), &prefix, 1024).await else {
            return;
        };
        if pairs.is_empty() {
            return;
        }
        info!(
            "sweeping {} orphaned MQTT session(s) from dead broker={} incarnation={}",
            pairs.len(),
            dead_broker_id,
            dead_incarnation
        );
        let now_ms = unix_now_ms();
        for (idx_key, _) in pairs {
            let Some(cid_bytes) = idx_key.strip_prefix(prefix.as_slice()) else {
                continue;
            };
            let Ok(client_id) = std::str::from_utf8(cid_bytes) else {
                continue;
            };
            if let Err(e) = self
                .recover_orphaned_session(client_id, dead_broker_id, dead_incarnation, now_ms)
                .await
            {
                warn!("failed to recover orphaned MQTT session '{client_id}': {e}");
            }
        }
    }

    async fn recover_orphaned_session(
        &self,
        client_id: &str,
        dead_broker_id: i32,
        dead_incarnation: u64,
        now_ms: u64,
    ) -> Result<(), BrokerError> {
        for _attempt in 0..5 {
            let mut txn = self.ctx.kv.begin_txn().await?;
            let idx_key = self
                .ks
                .session_by_broker(dead_broker_id, dead_incarnation, client_id);
            let lease_key = self.ks.session_lease(client_id);

            let Some(lease_raw) = txn.get(&lease_key).await? else {
                txn.delete(&idx_key).await?;
                let _ = txn.commit().await;
                return Ok(());
            };
            let Some(mut lease) = SessionLease::decode(&lease_raw) else {
                txn.delete(&idx_key).await?;
                let _ = txn.commit().await;
                return Ok(());
            };

            if lease.broker_id != dead_broker_id || lease.incarnation_id != dead_incarnation {
                txn.delete(&idx_key).await?;
                let _ = txn.commit().await;
                return Ok(());
            }

            let epoch = lease.session_epoch;
            let will_key = self.ks.will_data(client_id);
            let will_opt = txn
                .get(&will_key)
                .await?
                .and_then(|raw| WillRecord::decode(&raw))
                .filter(|w| w.session_epoch == epoch);

            let mut fire_immediately_due_key: Option<Vec<u8>> = None;
            if let Some(will) = will_opt {
                let effective_delay = will.delay_secs.min(lease.expiry_secs);
                let fire_at = now_ms.saturating_add((effective_delay as u64) * 1000);
                let due_key = self.ks.will_due(fire_at, client_id);
                // Always persist `will/due` atomically; if immediate publish fails, the timer
                // sweeper retries until delivery succeeds (never deleting `will/data` early!).
                txn.put(
                    due_key.clone(),
                    Bytes::copy_from_slice(&epoch.to_be_bytes()),
                )
                .await?;
                if effective_delay == 0 {
                    fire_immediately_due_key = Some(due_key);
                }
            }

            txn.delete(&idx_key).await?;
            lease.connected = false;
            lease.disconnected_at_ms = now_ms;
            if lease.expiry_secs == 0 {
                txn.put(
                    self.ks.session_exp(now_ms, client_id),
                    Bytes::copy_from_slice(&epoch.to_be_bytes()),
                )
                .await?;
            } else if lease.expiry_secs < u32::MAX {
                let exp_at = now_ms.saturating_add((lease.expiry_secs as u64) * 1000);
                txn.put(
                    self.ks.session_exp(exp_at, client_id),
                    Bytes::copy_from_slice(&epoch.to_be_bytes()),
                )
                .await?;
            }
            txn.put(lease_key, lease.encode()).await?;

            match txn.commit().await {
                Ok(()) => {
                    if let Some(due_key) = fire_immediately_due_key
                        && self
                            .fire_will_if_epoch_matches(client_id, epoch)
                            .await
                            .is_ok()
                    {
                        let _ = self.ctx.kv.delete(&due_key).await;
                    }
                    return Ok(());
                }
                Err(e) if e.is_conflict() => continue,
                Err(e) => return Err(e.into()),
            }
        }
        Ok(())
    }

    pub async fn sweep_due_wills(&self) {
        let now_ms = unix_now_ms();
        let start = self.ks.will_due_prefix();
        let end = self.ks.will_due_bound(now_ms);
        let Ok(pairs) = self.ctx.kv.scan_range(&start, &end, 256).await else {
            return;
        };
        for (due_key, val) in pairs {
            if val.len() < 8 {
                let _ = self.ctx.kv.delete(&due_key).await;
                continue;
            }
            let expected_epoch = u64::from_be_bytes(val[..8].try_into().unwrap());
            let Some(rest) = due_key.strip_prefix(start.as_slice()) else {
                continue;
            };
            if rest.len() <= 9 {
                let _ = self.ctx.kv.delete(&due_key).await;
                continue;
            }
            let Ok(client_id) = std::str::from_utf8(&rest[9..]) else {
                let _ = self.ctx.kv.delete(&due_key).await;
                continue;
            };
            // Delete `due_key` ONLY when fire succeeds (or epoch is already superseded); retain
            // `due_key` on transient publish/storage error so the next tick retries!
            match self
                .fire_will_if_epoch_matches(client_id, expected_epoch)
                .await
            {
                Ok(_) => {
                    let _ = self.ctx.kv.delete(&due_key).await;
                }
                Err(e) => {
                    warn!("will fire for '{client_id}' failed (will retry): {e}");
                }
            }
        }
    }

    async fn sweep_expired_sessions(&self) {
        let now_ms = unix_now_ms();
        let start = self.ks.session_exp_prefix();
        let end = self.ks.session_exp_bound(now_ms);
        let Ok(pairs) = self.ctx.kv.scan_range(&start, &end, 256).await else {
            return;
        };
        for (exp_key, val) in pairs {
            if val.len() < 8 {
                let _ = self.ctx.kv.delete(&exp_key).await;
                continue;
            }
            let expected_epoch = u64::from_be_bytes(val[..8].try_into().unwrap());
            let Some(rest) = exp_key.strip_prefix(start.as_slice()) else {
                continue;
            };
            if rest.len() <= 9 {
                let _ = self.ctx.kv.delete(&exp_key).await;
                continue;
            }
            let Ok(client_id) = std::str::from_utf8(&rest[9..]) else {
                let _ = self.ctx.kv.delete(&exp_key).await;
                continue;
            };
            if let Ok(Some(lease_raw)) = self.ctx.kv.get(&self.ks.session_lease(client_id)).await
                && let Some(lease) = SessionLease::decode(&lease_raw)
                && lease.session_epoch == expected_epoch
                && !lease.connected
            {
                // MQTT 5.0 §3.1.3.2.2: publish any pending Will at session expiry before GC!
                if let Err(e) = self
                    .fire_will_if_epoch_matches(client_id, expected_epoch)
                    .await
                {
                    warn!("session expiry will fire for '{client_id}' failed (deferring GC): {e}");
                    continue;
                }
                debug!(
                    "garbage-collecting expired MQTT session '{client_id}' (epoch={expected_epoch})"
                );
                let _ = purge_session_keys(&self.ctx, &self.ks, client_id).await;
            }
            let _ = self.ctx.kv.delete(&exp_key).await;
        }
    }
}

/// Delete all persistent session KV keys (`sub`, `cur`, `inflight`, `qos2_in`, `will/data`)
/// for `client_id` (used on `clean_start = true` and expired session GC).
pub async fn purge_session_keys(
    ctx: &BrokerContext,
    ks: &MqttKeyspace,
    client_id: &str,
) -> Result<(), BrokerError> {
    let mut ops = Vec::new();
    for prefix in [
        ks.session_sub_prefix(client_id),
        ks.session_cursor_prefix(client_id),
        ks.session_filter_floor_prefix(client_id),
        ks.session_inflight_prefix(client_id),
        ks.session_qos2_in_prefix(client_id),
    ] {
        let pairs = scan_all_prefix(ctx.kv.as_ref(), &prefix, 1024).await?;
        for (k, _) in pairs {
            ops.push(kv_store::KvWriteOp::Delete { key: k.to_vec() });
        }
    }
    if let Some(will_raw) = ctx.kv.get(&ks.will_data(client_id)).await?
        && let Some(will) = WillRecord::decode(&will_raw)
    {
        let _ = delete_chunked_payload(ctx.kv.as_ref(), &ks.will_chunk_prefix(), &will.payload_ref)
            .await;
        ops.push(kv_store::KvWriteOp::Delete {
            key: ks.will_data(client_id),
        });
    }
    if !ops.is_empty() {
        ctx.kv.write_batch(ops).await?;
    }
    Ok(())
}

fn unix_now_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis() as u64
}
