use std::time::Duration;

use common::errors::{InternalSnafu, StorageError};
use log::info;
use openraft::async_runtime::WatchReceiver;

use super::RaftMetadataBackend;
use super::types::{self, RaftCommandData, RaftResponse};
use crate::metadata::types::{DrainSafetyStatus, LeaderEndpoint, StreamRow};
use crate::peer::client::DrainSafetyOutcome;

impl RaftMetadataBackend {
    pub(crate) async fn schedule_state(
        &self,
    ) -> Result<(u64, Option<crate::metadata::schedule::Intent>), StorageError> {
        let term = self.raft_term_and_applied().0;
        let marker = self.read_linearizable(|r| r.schedule_intent()).await?;
        if !self.is_local_leader() || self.raft_term_and_applied().0 != term {
            return Err(crate::metadata::schedule::invalid("leadership changed"));
        }
        Ok((term, marker))
    }

    pub(super) async fn local_schedule_write(
        &self,
        cmd: RaftCommandData,
    ) -> Result<RaftResponse, StorageError> {
        self.propose_local_only(cmd)
            .await
            .map_err(|_| crate::metadata::schedule::invalid("local Raft write failed"))
    }

    pub(crate) async fn set_schedule_intent(
        &self,
        f: &crate::metadata::schedule::Fence,
        clear: bool,
    ) -> Result<bool, StorageError> {
        let data = serde_json::to_vec(f).map_err(crate::metadata::schedule::invalid)?;
        let cmd = types::schedule_command(self.stamp_now_ms(), &data, clear);
        self.local_schedule_write(cmd)
            .await?
            .into_error_or(|r| match r {
                RaftResponse::Bool(v) => Ok(v),
                other => Err(other),
            })
    }

    pub fn is_local_leader(&self) -> bool {
        let m = self.raft.metrics().borrow_watched().clone();
        m.current_leader == Some(self.node_id)
    }

    /// Resolve the current Raft leader's `(rpc_addr, raft_addr)` from local Raft metrics.
    pub fn current_leader_endpoint(&self) -> Option<LeaderEndpoint> {
        let m = self.raft.metrics().borrow_watched().clone();
        let leader_id = m.current_leader?;
        let node = m.membership_config.membership().get_node(&leader_id)?;
        Some(LeaderEndpoint {
            node_id: node.rpc_addr.clone(),
            peer_addr: node.raft_addr.clone(),
        })
    }

    /// Wait up to `timeout` for a Raft leader to be elected and return its endpoint.
    pub async fn wait_for_leader(&self, timeout: Duration) -> Option<LeaderEndpoint> {
        if let Some(ep) = self.current_leader_endpoint() {
            return Some(ep);
        }
        let mut rx = self.raft.metrics();
        let deadline = tokio::time::Instant::now() + timeout;
        loop {
            let remaining = deadline.saturating_duration_since(tokio::time::Instant::now());
            if remaining.is_zero() {
                return None;
            }
            match tokio::time::timeout(remaining, rx.changed()).await {
                Ok(Ok(())) => {
                    if let Some(ep) = self.current_leader_endpoint() {
                        return Some(ep);
                    }
                }
                _ => return self.current_leader_endpoint(),
            }
        }
    }

    /// Inspect a stream by name directly from this node's local RocksDB state
    /// machine without requiring Raft leadership (used to observe follower
    /// replication/snapshot catch-up).
    pub async fn get_stream_by_name_local(
        &self,
        name: &str,
    ) -> Result<Option<StreamRow>, StorageError> {
        let name = name.to_string();
        self.read_snap(move |r| r.get_stream_by_name(&name)).await
    }

    /// Quorum-verified local readiness check executed on the Raft Leader.
    pub async fn ping_local(&self) -> Result<(), StorageError> {
        self.ensure_linearizable().await?;
        self.read_snap(|r| r.get_inventory_metrics().map(|_| ()))
            .await
    }

    /// Readiness check for `/readyz`:
    /// - On the local Leader: verifies quorum via `ReadPolicy::ReadIndex` so a
    ///   partitioned former Leader immediately fails `/readyz` (`503`).
    /// - On a Follower: verifies local RocksDB readability and forwards a
    ///   lightweight `PingReq` to the active Leader to confirm connectivity
    ///   and cluster quorum.
    pub async fn ping(&self) -> Result<(), StorageError> {
        if self.is_local_leader() {
            return self.ping_local().await;
        }
        let Some(ep) = self.current_leader_endpoint() else {
            return InternalSnafu {
                message: "Raft cluster has no elected leader",
            }
            .fail();
        };
        self.read_snap(|r| r.get_inventory_metrics().map(|_| ()))
            .await?;
        if ep.peer_addr == self.self_peer_addr {
            return self.ping_local().await;
        }
        self.peer_client
            .ping_leader(
                &ep.peer_addr,
                self.request_timeout.min(Duration::from_secs(2)),
            )
            .await
    }

    /// Linearizable local drain-safety query (used on Leader SM).
    pub async fn get_cluster_drain_safety_local(
        &self,
        exclude_node_id: Option<&str>,
    ) -> Result<DrainSafetyStatus, StorageError> {
        self.ensure_linearizable().await?;
        let ex = exclude_node_id.map(ToString::to_string);
        self.read_snap(move |r| r.get_cluster_drain_safety(ex.as_deref()))
            .await
    }

    /// Cluster drain-safety query that transparently forwards from Follower SM
    /// to the active Raft Leader.
    pub async fn get_cluster_drain_safety(
        &self,
        exclude_node_id: Option<&str>,
    ) -> Result<DrainSafetyStatus, StorageError> {
        if self.is_local_leader() {
            return self.get_cluster_drain_safety_local(exclude_node_id).await;
        }
        let Some(ep) = self
            .wait_for_leader(self.request_timeout.min(Duration::from_millis(1500)))
            .await
        else {
            return InternalSnafu {
                message: "no Raft leader available for drain-safety query",
            }
            .fail();
        };
        if ep.peer_addr == self.self_peer_addr {
            return self.get_cluster_drain_safety_local(exclude_node_id).await;
        }
        match self
            .peer_client
            .query_drain_safety(&ep.peer_addr, exclude_node_id, self.request_timeout)
            .await?
        {
            DrainSafetyOutcome::Status(s) => Ok(s),
            DrainSafetyOutcome::LeaderHint(hint) => {
                if hint == self.self_peer_addr {
                    self.get_cluster_drain_safety_local(exclude_node_id).await
                } else {
                    match self
                        .peer_client
                        .query_drain_safety(&hint, exclude_node_id, self.request_timeout)
                        .await?
                    {
                        DrainSafetyOutcome::Status(s) => Ok(s),
                        DrainSafetyOutcome::LeaderHint(_) => InternalSnafu {
                            message: "leader changed repeatedly during drain-safety query",
                        }
                        .fail(),
                        DrainSafetyOutcome::Error(msg) => InternalSnafu { message: msg }.fail(),
                    }
                }
            }
            DrainSafetyOutcome::Error(msg) => InternalSnafu { message: msg }.fail(),
        }
    }

    pub async fn try_acquire_leadership(&self) -> Result<bool, StorageError> {
        if !self.is_local_leader() {
            return Ok(false);
        }
        Ok(self.ensure_linearizable().await.is_ok())
    }

    pub async fn renew_leadership(&self) -> Result<bool, StorageError> {
        self.try_acquire_leadership().await
    }

    /// Gracefully transfer Raft leadership to the most caught-up voter peer
    /// before shutting down.
    pub async fn release_leadership(&self) -> Result<(), StorageError> {
        if !self.is_local_leader() {
            return Ok(());
        }
        let metrics = self.raft.metrics().borrow_watched().clone();
        let voters: Vec<u64> = metrics
            .membership_config
            .membership()
            .voter_ids()
            .filter(|&id| id != self.node_id)
            .collect();
        if voters.is_empty() {
            return Ok(());
        }
        let best_target = if let Some(ref repl) = metrics.replication {
            voters
                .iter()
                .copied()
                .max_by_key(|id| {
                    repl.get(id)
                        .and_then(|opt| *opt)
                        .map_or(0u64, |log_id| log_id.index())
                })
                .unwrap_or(voters[0])
        } else {
            voters[0]
        };

        info!(
            "Raft node {} transferring leadership to voter {} on graceful stop",
            self.node_id, best_target
        );
        let _ = self.raft.trigger().transfer_leader(best_target).await;
        // Brief window for peer to take leadership before shutting down.
        let deadline = tokio::time::Instant::now() + Duration::from_millis(500);
        let mut rx = self.raft.metrics();
        while self.is_local_leader() && tokio::time::Instant::now() < deadline {
            let rem = deadline.saturating_duration_since(tokio::time::Instant::now());
            if tokio::time::timeout(rem, rx.changed()).await.is_err() {
                break;
            }
        }
        Ok(())
    }

    pub async fn get_leader_endpoint(&self) -> Result<Option<LeaderEndpoint>, StorageError> {
        Ok(self.current_leader_endpoint())
    }

    pub async fn get_leader(&self) -> Result<Option<String>, StorageError> {
        Ok(self.current_leader_endpoint().map(|ep| ep.node_id))
    }
}
