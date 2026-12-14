//! Periodic `$SYS/broker/*` telemetry publisher (MQTT §4.7.2 convention).

use std::sync::Arc;
use std::sync::atomic::Ordering;
use std::time::Duration;

use fastant::Instant;

use broker_core::BrokerContext;
use broker_core::record_batch::MqttRecordMeta;
use bytes::Bytes;
use tokio::sync::watch;
use tokio::task::JoinHandle;

use crate::retained::RetainedStore;
use crate::store::MqttStateStore;
use crate::sub_trie::LocalSubTrie;

/// Spawn a background task that periodically publishes standard `$SYS/broker/*` metrics
/// (`uptime`, `clients/connected`, `messages/received`, `messages/sent`, `retained/count`)
/// as retained QoS 0 messages isolated under the `$` namespace (`[MQTT-4.7.2-1]`).
pub fn spawn_sys_topic_publisher(
    ctx: Arc<BrokerContext>,
    store: MqttStateStore,
    local_subs: Arc<LocalSubTrie>,
    retained: Arc<RetainedStore>,
    interval_secs: u64,
    mut shutdown_rx: watch::Receiver<bool>,
) -> JoinHandle<()> {
    let started = Instant::now();
    tokio::spawn(async move {
        let mut ticker = tokio::time::interval(Duration::from_secs(interval_secs.max(1)));
        ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
        loop {
            tokio::select! {
                _ = ticker.tick() => {
                    publish_sys_snapshot(&ctx, &store, &local_subs, &retained, started.elapsed().as_secs()).await;
                }
                _ = shutdown_rx.changed() => {
                    if *shutdown_rx.borrow() {
                        break;
                    }
                }
            }
        }
    })
}

async fn publish_sys_snapshot(
    ctx: &BrokerContext,
    store: &MqttStateStore,
    local_subs: &LocalSubTrie,
    retained: &RetainedStore,
    uptime_secs: u64,
) {
    let active_conns = ctx.metrics.mqtt_active_connections.load(Ordering::Relaxed);
    let msgs_in = ctx.metrics.mqtt_publishes_in_total.load(Ordering::Relaxed);
    let msgs_out = ctx.metrics.mqtt_publishes_out_total.load(Ordering::Relaxed);
    let retained_count = store.count_retained().await.unwrap_or(0);

    let entries = [
        ("$SYS/broker/uptime", format!("{uptime_secs} seconds")),
        ("$SYS/broker/clients/connected", active_conns.to_string()),
        ("$SYS/broker/messages/received", msgs_in.to_string()),
        ("$SYS/broker/messages/sent", msgs_out.to_string()),
        ("$SYS/broker/retained/count", retained_count.to_string()),
    ];

    let meta = MqttRecordMeta {
        qos: 0,
        retain: true,
        ..Default::default()
    };

    for (topic, val) in entries {
        let payload = Bytes::from(val);
        let _ = retained
            .put_or_delete(topic, payload.clone(), meta.clone())
            .await;
        local_subs.fanout_local_qos0(topic, payload, &meta, None);
    }
}
