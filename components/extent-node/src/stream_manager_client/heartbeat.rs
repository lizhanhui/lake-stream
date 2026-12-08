use std::sync::Arc;
use std::time::Duration;

use common::errors::{InternalSnafu, StorageError};
use common::types::{NodeMetrics, Opcode};
use futures_util::{SinkExt, StreamExt};
use log::{info, warn};
use rpc::frame::{Frame, VariableHeader};
use tokio::sync::oneshot;

use super::{NodeRegistration, StreamManagerClient};
use crate::ExtentNode;
use crate::store::ExtentNodeStore;

impl StreamManagerClient {
    // ── Heartbeat connection ────────────────────────────────────────────

    /// Reconnection loop for the heartbeat connection.
    #[allow(clippy::too_many_arguments)]
    pub(super) async fn heartbeat_loop(
        store: Arc<ExtentNodeStore>,
        registration: NodeRegistration,
        stream_manager_addrs: Vec<String>,
        heartbeat_interval_ms: u32,
        mut shutdown_rx: oneshot::Receiver<()>,
        rpc_connect_timeout: Duration,
        rpc_request_timeout: Duration,
    ) {
        if stream_manager_addrs.is_empty() {
            let _ = shutdown_rx.await;
            return;
        }
        let mut addr_index: usize = 0;
        loop {
            let addr = &stream_manager_addrs[addr_index % stream_manager_addrs.len()];
            match Self::heartbeat_session(
                &store,
                &registration,
                addr,
                heartbeat_interval_ms,
                &mut shutdown_rx,
                rpc_connect_timeout,
                rpc_request_timeout,
            )
            .await
            {
                Ok(true) => {
                    info!("sent Disconnect to StreamManager; shutting down");
                    return;
                }
                Ok(false) => {
                    info!("StreamManager heartbeat connection to {addr} closed gracefully");
                }
                Err(e) => {
                    warn!("StreamManager heartbeat connection to {addr} failed: {e}");
                }
            }
            addr_index += 1;
            tokio::select! {
                _ = tokio::time::sleep(Duration::from_secs(2)) => {}
                _ = &mut shutdown_rx => {
                    info!("heartbeat loop received shutdown signal during reconnect wait");
                    return;
                }
            }
        }
    }

    /// Single heartbeat session: Connect, heartbeat loop, Disconnect on shutdown.
    #[allow(clippy::too_many_arguments)]
    pub(super) async fn heartbeat_session(
        store: &Arc<ExtentNodeStore>,
        registration: &NodeRegistration,
        stream_manager_addr: &str,
        heartbeat_interval_ms: u32,
        shutdown_rx: &mut oneshot::Receiver<()>,
        rpc_connect_timeout: Duration,
        rpc_request_timeout: Duration,
    ) -> Result<bool, StorageError> {
        let node_id = registration.node_id.as_str();
        let mut framed = Self::connect_and_handshake(
            registration,
            stream_manager_addr,
            heartbeat_interval_ms,
            rpc_connect_timeout,
            rpc_request_timeout,
        )
        .await?;
        info!("heartbeat connection established to StreamManager at {stream_manager_addr}");

        let interval_duration = Duration::from_millis(heartbeat_interval_ms as u64);
        let mut heartbeat_interval = tokio::time::interval(interval_duration);
        heartbeat_interval.tick().await; // consume the first immediate tick
        let mut request_id = 1u32;

        loop {
            tokio::select! {
                _ = heartbeat_interval.tick() => {}
                _ = &mut *shutdown_rx => {
                    // Graceful shutdown: send Disconnect before closing.
                    info!("shutdown signal received; sending Disconnect to StreamManager");
                    let disconnect_frame = Frame::new(
                        VariableHeader::Disconnect {
                            request_id,
                            node_id: node_id.to_string(),
                        },
                        None,
                    );
                    if let Err(e) = framed.send(disconnect_frame).await {
                        warn!("failed to send Disconnect to StreamManager: {e}");
                        return Ok(true);
                    }
                    match tokio::time::timeout(Duration::from_millis(500), framed.next()).await {
                        Ok(Some(Ok(resp))) if resp.opcode() == Opcode::Disconnect => {
                            info!("received DisconnectAck from StreamManager");
                        }
                        Ok(Some(Ok(resp))) => {
                            warn!("unexpected response to Disconnect: {:?}", resp.opcode());
                        }
                        Ok(Some(Err(e))) => {
                            warn!("error reading DisconnectAck: {e}");
                        }
                        Ok(None) => {
                            warn!("StreamManager closed connection before DisconnectAck");
                        }
                        Err(_) => {
                            warn!("timed out waiting for DisconnectAck");
                        }
                    }
                    return Ok(true);
                }
            }

            // Snapshot metrics from the store (lock-free: uses atomic swap).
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
            // When this node's S3 upload path is impaired (consecutive flush errors >= threshold),
            // report `available_memory_bytes = 0` so StreamManager's Allocator penalizes this node
            // and routes failover primaries to healthy ExtentNodes without wire changes.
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
                    request_id,
                    node_id: node_id.to_string(),
                    metrics,
                },
                None,
            );
            request_id = request_id.wrapping_add(1);

            tokio::time::timeout(rpc_request_timeout, framed.send(hb_frame))
                .await
                .map_err(|_| {
                    InternalSnafu {
                        message: "timeout sending Heartbeat",
                    }
                    .build()
                })??;

            match tokio::time::timeout(rpc_request_timeout, framed.next()).await {
                Ok(Some(Ok(resp)))
                    if matches!(resp.variable_header, VariableHeader::HeartbeatAck { .. }) =>
                {
                    // Heartbeat acknowledged.
                }
                Ok(Some(Ok(resp))) => {
                    warn!("unexpected heartbeat response: {:?}", resp.variable_header);
                }
                Ok(Some(Err(e))) => return Err(e),
                Ok(None) => {
                    return Err(InternalSnafu {
                        message: "StreamManager connection closed",
                    }
                    .build());
                }
                Err(_) => {
                    return Err(InternalSnafu {
                        message: "timeout waiting for Heartbeat response",
                    }
                    .build());
                }
            }
        }
    }
}
