//! Stateless Last Will & Testament (`WillCoordinator`) and offline Persistent Session GC.
//!
//! Handles:
//! - Immediate Will publishing on abrupt disconnect (`delay == 0`) via `PublishRouter` + `RetainedStore`
//! - Delayed Will scheduling (`will/due/{fire_at_ms}/{client_id}`) fenced by `session_epoch`
//! - Zero-heartbeat dead-broker orphan recovery by scanning `sess/by_broker/{dead_broker}/{dead_inc}/`
//! - Expired offline Persistent Session garbage collection (`sess/exp/{expire_at_ms}/{client_id}`)

use std::sync::Arc;
use std::sync::atomic::Ordering;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use broker_core::BrokerContext;
use broker_core::errors::BrokerError;
use broker_core::publish::MqttPublishInput;
use kv_store::chunk::{delete_chunked_payload, load_chunked_payload};
use log::{debug, info, warn};
use tokio::sync::watch;
use tokio::task::JoinHandle;

use crate::keys::{MqttKeyspace, SessionLease, WillRecord};
use crate::retained::RetainedStore;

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

    /// Spawn background controller timer loop (delayed Wills + session expiry) and dead-broker
    /// orphan sweep listener.
    pub fn spawn_background(
        self: &Arc<Self>,
        mut shutdown_rx: watch::Receiver<bool>,
    ) -> Vec<JoinHandle<()>> {
        let mut handles = Vec::with_capacity(2);

        // 1. Periodic timer sweeper (250ms tick on controller broker).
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

        // 2. Dead-broker orphan sweep (reacts immediately when BrokerRegistry expires a peer).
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

    /// Publish a Will message if `client_id` is still at `expected_epoch`, deleting `will/data`
    /// atomically inside a fenced `KvTransaction`.
    pub async fn fire_will_if_epoch_matches(
        &self,
        client_id: &str,
        expected_epoch: u64,
    ) -> Result<bool, BrokerError> {
        for _attempt in 0..5 {
            let mut txn = self.ctx.kv.begin_txn().await?;
            let lease_key = self.ks.session_lease(client_id);
            let Some(lease_raw) = txn.get(&lease_key).await? else {
                let _ = txn.rollback().await;
                return Ok(false);
            };
            let Some(lease) = SessionLease::decode(&lease_raw) else {
                let _ = txn.rollback().await;
                return Ok(false);
            };
            if lease.session_epoch != expected_epoch {
                let _ = txn.rollback().await;
                return Ok(false);
            }

            let will_key = self.ks.will_data(client_id);
            let Some(will_raw) = txn.get(&will_key).await? else {
                let _ = txn.rollback().await;
                return Ok(false);
            };
            let Some(will) = WillRecord::decode(&will_raw) else {
                txn.delete(&will_key).await?;
                let _ = txn.commit().await;
                return Ok(false);
            };
            if will.session_epoch != expected_epoch {
                let _ = txn.rollback().await;
                return Ok(false);
            }

            txn.delete(&will_key).await?;
            match txn.commit().await {
                Ok(()) => {
                    self.dispatch_will_record(will).await?;
                    return Ok(true);
                }
                Err(e) if e.is_conflict() => continue,
                Err(e) => return Err(e.into()),
            }
        }
        Ok(false)
    }

    async fn dispatch_will_record(&self, will: WillRecord) -> Result<(), BrokerError> {
        let chunk_prefix = self.ks.will_chunk_prefix();
        let payload =
            load_chunked_payload(self.ctx.kv.as_ref(), &chunk_prefix, &will.payload_ref).await?;
        let _ =
            delete_chunked_payload(self.ctx.kv.as_ref(), &chunk_prefix, &will.payload_ref).await;

        if will.meta.retain {
            let _ = self
                .retained
                .put_or_delete(&will.topic, payload.clone(), will.meta.clone())
                .await;
        }
        let _ = self
            .ctx
            .publish_router
            .publish_mqtt(MqttPublishInput {
                topic: will.topic,
                payload,
                meta: will.meta,
            })
            .await?;
        self.ctx
            .metrics
            .mqtt_wills_fired_total
            .fetch_add(1, Ordering::Relaxed);
        Ok(())
    }

    /// Trigger dead-broker orphan sweep for `(dead_broker_id, dead_incarnation)`.
    pub async fn sweep_dead_broker(&self, dead_broker_id: i32, dead_incarnation: u64) {
        let prefix = self
            .ks
            .session_by_broker_prefix(dead_broker_id, dead_incarnation);
        let Ok(pairs) = self.ctx.kv.scan_prefix(&prefix, 65_536).await else {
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

            // Client already reconnected elsewhere — just prune the stale secondary index entry.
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

            let mut fire_now: Option<WillRecord> = None;
            if let Some(will) = will_opt {
                let effective_delay = will.delay_secs.min(lease.expiry_secs);
                if effective_delay == 0 {
                    txn.delete(&will_key).await?;
                    fire_now = Some(will);
                } else {
                    let fire_at = now_ms.saturating_add((effective_delay as u64) * 1000);
                    txn.put(
                        self.ks.will_due(fire_at, client_id),
                        bytes::Bytes::copy_from_slice(&epoch.to_be_bytes()),
                    )
                    .await?;
                }
            }

            txn.delete(&idx_key).await?;
            lease.connected = false;
            lease.disconnected_at_ms = now_ms;
            if lease.expiry_secs == 0 {
                // Schedule immediate GC of ephemeral session keys.
                txn.put(
                    self.ks.session_exp(now_ms, client_id),
                    bytes::Bytes::copy_from_slice(&epoch.to_be_bytes()),
                )
                .await?;
            } else if lease.expiry_secs < u32::MAX {
                let exp_at = now_ms.saturating_add((lease.expiry_secs as u64) * 1000);
                txn.put(
                    self.ks.session_exp(exp_at, client_id),
                    bytes::Bytes::copy_from_slice(&epoch.to_be_bytes()),
                )
                .await?;
            }
            txn.put(lease_key, lease.encode()).await?;

            match txn.commit().await {
                Ok(()) => {
                    if let Some(will) = fire_now {
                        let _ = self.dispatch_will_record(will).await;
                    }
                    return Ok(());
                }
                Err(e) if e.is_conflict() => continue,
                Err(e) => return Err(e.into()),
            }
        }
        Ok(())
    }

    async fn sweep_due_wills(&self) {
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
            // Key layout: `{prefix}{ts:8B}/{client_id}`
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
            let _ = self
                .fire_will_if_epoch_matches(client_id, expected_epoch)
                .await;
            let _ = self.ctx.kv.delete(&due_key).await;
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
            let _ = self.ctx.kv.delete(&exp_key).await;
            if val.len() < 8 {
                continue;
            }
            let expected_epoch = u64::from_be_bytes(val[..8].try_into().unwrap());
            let Some(rest) = exp_key.strip_prefix(start.as_slice()) else {
                continue;
            };
            if rest.len() <= 9 {
                continue;
            }
            let Ok(client_id) = std::str::from_utf8(&rest[9..]) else {
                continue;
            };
            if let Ok(Some(lease_raw)) = self.ctx.kv.get(&self.ks.session_lease(client_id)).await
                && let Some(lease) = SessionLease::decode(&lease_raw)
                && lease.session_epoch == expected_epoch
                && !lease.connected
            {
                debug!(
                    "garbage-collecting expired MQTT session '{client_id}' (epoch={expected_epoch})"
                );
                let _ = purge_session_keys(&self.ctx, &self.ks, client_id).await;
            }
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
        ks.session_inflight_prefix(client_id),
        ks.session_qos2_in_prefix(client_id),
    ] {
        let pairs = ctx.kv.scan_prefix(&prefix, 65_536).await?;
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
