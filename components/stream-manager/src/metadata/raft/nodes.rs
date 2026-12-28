use std::collections::HashMap;

use common::errors::StorageError;
use common::types::{Epoch, NodeDetail, NodeMetrics, StreamId};

use super::RaftMetadataBackend;
use super::types::{
    RaftResponse, build_cmd_heartbeat_node, build_cmd_mark_node_alive_from_draining,
    build_cmd_mark_node_dead, build_cmd_mark_node_draining, build_cmd_persist_node_metrics,
    build_cmd_register_node,
};
use crate::metadata::types::{AllocationSnapshot, NodeRow, SealContext, StaleExtentRow};

impl RaftMetadataBackend {
    pub async fn register_node(
        &self,
        node_id: &str,
        addr: &str,
        heartbeat_interval_ms: u32,
        availability_zone: &str,
        placement_group: &str,
    ) -> Result<(), StorageError> {
        self.register_node_with_incarnation(
            node_id,
            addr,
            heartbeat_interval_ms,
            availability_zone,
            placement_group,
            0,
        )
        .await
    }

    pub async fn register_node_with_incarnation(
        &self,
        node_id: &str,
        addr: &str,
        heartbeat_interval_ms: u32,
        availability_zone: &str,
        placement_group: &str,
        incarnation_id: u64,
    ) -> Result<(), StorageError> {
        self.register_node_with_capabilities(
            node_id,
            addr,
            heartbeat_interval_ms,
            availability_zone,
            placement_group,
            incarnation_id,
            false,
        )
        .await
    }

    #[allow(clippy::too_many_arguments)]
    pub async fn register_node_with_capabilities(
        &self,
        node_id: &str,
        addr: &str,
        heartbeat_interval_ms: u32,
        availability_zone: &str,
        placement_group: &str,
        incarnation_id: u64,
        journal_enabled: bool,
    ) -> Result<(), StorageError> {
        let cmd = build_cmd_register_node(
            self.stamp_now_ms(),
            node_id,
            addr,
            heartbeat_interval_ms,
            availability_zone,
            placement_group,
            incarnation_id,
            journal_enabled,
        );
        self.propose(cmd).await?.into_error_or(|r| match r {
            RaftResponse::Unit => Ok(()),
            other => Err(other),
        })
    }

    pub async fn update_heartbeat(&self, node_id: &str) -> Result<(), StorageError> {
        let cmd = build_cmd_heartbeat_node(self.stamp_now_ms(), node_id, None);
        self.propose(cmd).await?.into_error_or(|r| match r {
            RaftResponse::Unit => Ok(()),
            other => Err(other),
        })
    }

    pub async fn heartbeat_and_persist_metrics(
        &self,
        node_id: &str,
        metrics: &NodeMetrics,
    ) -> Result<(), StorageError> {
        let cmd = build_cmd_heartbeat_node(self.stamp_now_ms(), node_id, Some(metrics));
        self.propose(cmd).await?.into_error_or(|r| match r {
            RaftResponse::Unit => Ok(()),
            other => Err(other),
        })
    }

    pub async fn persist_node_metrics(
        &self,
        node_id: &str,
        metrics: &NodeMetrics,
    ) -> Result<(), StorageError> {
        let cmd = build_cmd_persist_node_metrics(self.stamp_now_ms(), node_id, metrics);
        self.propose(cmd).await?.into_error_or(|r| match r {
            RaftResponse::Unit => Ok(()),
            other => Err(other),
        })
    }

    pub async fn get_alive_nodes(&self) -> Result<Vec<NodeRow>, StorageError> {
        self.read_linearizable(|r| r.get_alive_nodes()).await
    }

    pub async fn get_draining_nodes(&self) -> Result<Vec<NodeRow>, StorageError> {
        self.read_linearizable(|r| r.get_draining_nodes()).await
    }

    pub async fn get_expired_nodes(&self) -> Result<Vec<NodeRow>, StorageError> {
        self.read_linearizable(|r| r.get_expired_nodes()).await
    }

    pub async fn mark_node_dead(&self, node_id: &str) -> Result<(), StorageError> {
        let cmd = build_cmd_mark_node_dead(self.stamp_now_ms(), node_id);
        self.propose(cmd).await?.into_error_or(|r| match r {
            RaftResponse::Unit => Ok(()),
            other => Err(other),
        })
    }

    pub async fn resolve_node(&self, target: &str) -> Result<Option<NodeRow>, StorageError> {
        let t = target.to_string();
        self.read_linearizable(move |r| r.resolve_node(&t)).await
    }

    pub async fn mark_node_draining(
        &self,
        node_id: &str,
        mode: common::types::IsolateMode,
    ) -> Result<NodeRow, StorageError> {
        let cmd = build_cmd_mark_node_draining(self.stamp_now_ms(), node_id, mode);
        self.propose(cmd).await?.into_error_or(|r| match r {
            RaftResponse::Node(n) => Ok((*n).into()),
            other => Err(other),
        })
    }

    pub async fn mark_node_alive_from_draining(
        &self,
        node_id: &str,
    ) -> Result<NodeRow, StorageError> {
        let cmd = build_cmd_mark_node_alive_from_draining(self.stamp_now_ms(), node_id);
        self.propose(cmd).await?.into_error_or(|r| match r {
            RaftResponse::Node(n) => Ok((*n).into()),
            other => Err(other),
        })
    }

    pub async fn get_active_streams_on_node(
        &self,
        node_addr: &str,
    ) -> Result<Vec<(StreamId, Epoch)>, StorageError> {
        let a = node_addr.to_string();
        self.read_linearizable(move |r| r.get_active_streams_on_node(&a))
            .await
    }

    pub async fn get_active_streams_on_draining_nodes(
        &self,
    ) -> Result<Vec<(StreamId, Epoch)>, StorageError> {
        self.read_linearizable(|r| r.get_active_streams_on_draining_nodes())
            .await
    }

    pub async fn has_draining_replica(
        &self,
        stream_id: StreamId,
        epoch: Epoch,
    ) -> Result<bool, StorageError> {
        self.read_linearizable(move |r| r.has_draining_replica(stream_id, epoch))
            .await
    }

    pub async fn get_unflushed_sealed_s3_extents_on_node(
        &self,
        node_addr: &str,
    ) -> Result<Vec<StaleExtentRow>, StorageError> {
        let a = node_addr.to_string();
        self.read_linearizable(move |r| r.get_unflushed_sealed_s3_extents_on_node(&a))
            .await
    }

    pub async fn is_node_draining(&self, node_id: &str) -> Result<bool, StorageError> {
        let nid = node_id.to_string();
        self.read_linearizable(move |r| r.is_node_draining(&nid))
            .await
    }

    pub async fn has_any_draining_node(&self) -> Result<bool, StorageError> {
        self.read_linearizable(|r| r.has_any_draining_node()).await
    }

    pub async fn describe_nodes(
        &self,
        target: Option<&str>,
    ) -> Result<Vec<NodeDetail>, StorageError> {
        let t = target.map(ToString::to_string);
        self.read_linearizable(move |r| r.describe_nodes(t.as_deref()))
            .await
    }

    pub async fn get_all_node_metrics(&self) -> Result<HashMap<String, NodeMetrics>, StorageError> {
        self.read_linearizable(|r| r.get_all_node_metrics()).await
    }

    pub async fn get_primary_counts_by_addr(&self) -> Result<HashMap<String, u32>, StorageError> {
        self.read_linearizable(|r| r.get_primary_counts_by_addr())
            .await
    }

    pub async fn get_allocation_snapshot(&self) -> Result<AllocationSnapshot, StorageError> {
        self.read_linearizable(|r| r.get_allocation_snapshot())
            .await
    }

    pub async fn get_seal_context(
        &self,
        stream_id: StreamId,
        expected_epoch: Epoch,
    ) -> Result<Option<SealContext>, StorageError> {
        self.read_linearizable(move |r| r.get_seal_context(stream_id, expected_epoch))
            .await
    }

    pub async fn get_epoch_durable_floor(
        &self,
        stream_id: StreamId,
        expected_epoch: Epoch,
    ) -> Result<Option<crate::metadata::EpochDurableFloor>, StorageError> {
        self.read_linearizable(move |r| r.get_epoch_durable_floor(stream_id, expected_epoch))
            .await
    }

    pub async fn is_node_alive_by_addr(&self, addr: &str) -> Result<bool, StorageError> {
        let a = addr.to_string();
        self.read_linearizable(move |r| r.is_node_alive_by_addr(&a))
            .await
    }

    pub async fn get_stale_immutable_extents(
        &self,
        threshold_secs: u64,
    ) -> Result<Vec<StaleExtentRow>, StorageError> {
        self.read_linearizable(move |r| r.get_stale_immutable_extents(threshold_secs))
            .await
    }
}
