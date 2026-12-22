use std::sync::Arc;
use std::time::Duration;

use common::types::NodeMetrics;
use log::{info, warn};
use rpc::frame::{Frame, VariableHeader};
use tokio::sync::oneshot;

use super::{StreamManagerClient, StreamManagerSession};
use crate::ExtentNode;
use crate::store::ExtentNodeStore;

impl StreamManagerClient {
    /// Periodic heartbeat loop sharing the single multiplexed [`StreamManagerSession`].
    pub(super) async fn heartbeat_loop(
        store: Arc<ExtentNodeStore>,
        session: Arc<StreamManagerSession>,
        heartbeat_interval_ms: u32,
        mut shutdown_rx: oneshot::Receiver<()>,
        rpc_request_timeout: Duration,
    ) {
        if !session.has_addrs() {
            let _ = shutdown_rx.await;
            return;
        }

        // Eagerly establish the initial Connect handshake on startup with short retry.
        while session.get_or_connect().await.is_err() {
            tokio::select! {
                _ = tokio::time::sleep(Duration::from_millis(500)) => {}
                _ = &mut shutdown_rx => {
                    info!("heartbeat loop received shutdown signal during initial connect");
                    return;
                }
            }
        }

        let interval_duration = Duration::from_millis((heartbeat_interval_ms as u64).max(1));
        let mut heartbeat_interval = tokio::time::interval(interval_duration);
        heartbeat_interval.tick().await; // consume immediate first tick
        let mut sampler = super::schedule::Sampler::default();
        let journal_impaired_notify = store.journal_impaired_notify();

        loop {
            let mut journal_capability_changed = false;
            tokio::select! {
                _ = heartbeat_interval.tick() => {}
                _ = journal_impaired_notify.notified() => {
                    journal_capability_changed = true;
                }
                _ = &mut shutdown_rx => {
                    session.send_disconnect().await;
                    return;
                }
            }

            // Withdraw `journal_enabled` immediately on StreamManager if the local
            // journal became impaired so no new `JournalS3` placements route here.
            if session.update_journal_enabled(store.has_healthy_journal())
                || journal_capability_changed
            {
                session.resync_capabilities().await;
            }

            let (appends, bytes_written, active_count) = store.snapshot_metrics();
            let elapsed_secs = (heartbeat_interval_ms as f64) / 1000.0;
            let appends_per_sec = if elapsed_secs > 0.0 {
                (appends as f64 / elapsed_secs) as u32
            } else {
                0
            };
            let bytes_per_sec = if elapsed_secs > 0.0 {
                (bytes_written as f64 / elapsed_secs) as u64
            } else {
                0
            };

            let (avail_mem, total_mem) = ExtentNode::get_memory_info();
            let effective_avail_mem = if store.is_s3_impaired() { 0 } else { avail_mem };

            let metrics = NodeMetrics {
                available_memory_bytes: effective_avail_mem,
                total_memory_bytes: total_mem,
                appends_per_sec,
                active_extent_count: active_count,
                bytes_written_per_sec: bytes_per_sec,
            };

            let hb_frame = Frame::new(
                VariableHeader::Heartbeat {
                    request_id: session.alloc_request_id(),
                    node_id: session.registration.node_id.clone(),
                    metrics,
                    arena: common::types::ArenaReport {
                        limit: store.arena_budget.max_bytes(),
                        windows: store.arena_budget.minimum_windows(),
                    },
                },
                sampler.poll(&store, session.registration.incarnation_id),
            );

            match session
                .send_request_with_timeout(hb_frame, rpc_request_timeout, true)
                .await
            {
                Ok((client, resp, addr)) => match resp.variable_header {
                    VariableHeader::HeartbeatAck { arena_hints, .. } => {
                        sampler.request(
                            &store,
                            resp.payload.as_deref() == Some(common::schedule::REQUEST),
                        );
                        store.arena_budget.update_peer_growth(
                            arena_hints
                                .into_iter()
                                .map(|hint| (hint.addr, hint.multiplier))
                                .collect(),
                        );
                    }
                    _ => {
                        warn!(
                            "unexpected heartbeat response from StreamManager {addr}: {:?} ({}); failing over session",
                            resp.variable_header,
                            resp.error_message()
                        );
                        session.invalidate(&client).await;
                    }
                },
                Err(e) => {
                    warn!("StreamManager heartbeat failed: {e}");
                }
            }
        }
    }
}
