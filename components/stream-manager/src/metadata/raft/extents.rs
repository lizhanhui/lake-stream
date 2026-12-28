use common::errors::StorageError;
use common::producer_state::ProducerStateUpdate;
use common::types::{
    Epoch, ExtentId, ExtentInfo, ExtentProgressEntry, ExtentState, NodeState, ReplicaDetail,
    StreamId,
};

use super::RaftMetadataBackend;
use super::types::{
    RaftResponse, build_cmd_bump_epoch_and_seal_allocate, build_cmd_prune_expired_metadata,
    build_cmd_reconcile_extents, build_cmd_record_extent_flushed,
    build_cmd_record_extent_progress_batch, build_cmd_record_extent_sealed,
    build_cmd_seal_epoch_only,
};
use crate::metadata::types::{
    AllocatedTransition, ClusterInventorySnapshot, EpochSealResult, ExtentRow, InitialActivation,
    MetadataGcStats, SeekTimestampDbResult, StreamReplicaRow,
};

impl RaftMetadataBackend {
    // ── Epoch seal & extents ──

    #[allow(clippy::too_many_arguments)]
    pub async fn bump_epoch_and_seal_allocate(
        &self,
        stream_id: StreamId,
        expected_epoch: Epoch,
        extent_id: ExtentId,
        end_offset: u64,
        first_timestamp_ms: u64,
        max_timestamp_ms: u64,
        nodes: &[(String, u8)],
        reconciled_extents: &[(ExtentId, u64, u64, ExtentState, u64, u64)],
        producer_state: &ProducerStateUpdate,
        initial_activation: InitialActivation,
    ) -> Result<(EpochSealResult, Option<AllocatedTransition>), StorageError> {
        self.bump_epoch_and_seal_allocate_inner(
            stream_id,
            expected_epoch,
            extent_id,
            end_offset,
            first_timestamp_ms,
            max_timestamp_ms,
            nodes,
            reconciled_extents,
            producer_state,
            false,
            initial_activation,
            None,
            crate::metadata::types::WalFenceCommit::default(),
        )
        .await
    }

    pub async fn bump_epoch_if_unready(
        &self,
        stream_id: StreamId,
        expected_epoch: Epoch,
        extent_id: ExtentId,
        start_offset: u64,
        nodes: &[(String, u8)],
    ) -> Result<(EpochSealResult, Option<AllocatedTransition>), StorageError> {
        self.bump_epoch_and_seal_allocate_inner(
            stream_id,
            expected_epoch,
            extent_id,
            start_offset,
            0,
            0,
            nodes,
            &[],
            &ProducerStateUpdate::Preserve,
            true,
            InitialActivation::Pending,
            None,
            crate::metadata::types::WalFenceCommit::default(),
        )
        .await
    }

    #[allow(clippy::too_many_arguments)]
    pub(crate) async fn bump_epoch_and_seal_allocate_inner(
        &self,
        stream_id: StreamId,
        expected_epoch: Epoch,
        extent_id: ExtentId,
        end_offset: u64,
        first_timestamp_ms: u64,
        max_timestamp_ms: u64,
        nodes: &[(String, u8)],
        reconciled_extents: &[(ExtentId, u64, u64, ExtentState, u64, u64)],
        producer_state: &ProducerStateUpdate,
        require_unready: bool,
        initial_activation: InitialActivation,
        schedule: Option<&crate::metadata::schedule::CommitGuard>,
        wal_fence: crate::metadata::types::WalFenceCommit,
    ) -> Result<(EpochSealResult, Option<AllocatedTransition>), StorageError> {
        let cmd = build_cmd_bump_epoch_and_seal_allocate(
            self.stamp_now_ms(),
            stream_id,
            expected_epoch,
            extent_id,
            end_offset,
            first_timestamp_ms,
            max_timestamp_ms,
            nodes,
            reconciled_extents,
            producer_state,
            require_unready,
            initial_activation.is_ready(),
            schedule
                .map(serde_json::to_vec)
                .transpose()
                .map_err(crate::metadata::schedule::invalid)?
                .as_deref(),
            wal_fence,
        );
        let response = if schedule.is_some() {
            self.local_schedule_write(cmd).await?
        } else {
            self.propose(cmd).await?
        };
        response.into_error_or(|r| match r {
            RaftResponse::EpochSeal(w) => Ok(w.into_result_and_allocated()),
            other => Err(other),
        })
    }

    #[allow(clippy::too_many_arguments)]
    pub async fn record_extent_sealed(
        &self,
        stream_id: StreamId,
        epoch: Epoch,
        sealed_extent_id: ExtentId,
        start_offset: u64,
        end_offset: u64,
        first_timestamp_ms: u64,
        max_timestamp_ms: u64,
        new_extent_id: ExtentId,
        producer_state: Option<&[u8]>,
    ) -> Result<bool, StorageError> {
        let cmd = build_cmd_record_extent_sealed(
            self.stamp_now_ms(),
            stream_id,
            epoch,
            sealed_extent_id,
            start_offset,
            end_offset,
            first_timestamp_ms,
            max_timestamp_ms,
            new_extent_id,
            producer_state,
        );
        self.propose(cmd).await?.into_error_or(|r| match r {
            RaftResponse::Bool(b) => Ok(b),
            other => Err(other),
        })
    }

    #[allow(clippy::too_many_arguments)]
    pub async fn seal_epoch_only(
        &self,
        stream_id: StreamId,
        expected_epoch: Epoch,
        sealed_extent_id: ExtentId,
        end_offset: u64,
        first_timestamp_ms: u64,
        max_timestamp_ms: u64,
        reconciled_extents: &[(ExtentId, u64, u64, ExtentState, u64, u64)],
        producer_state: &ProducerStateUpdate,
    ) -> Result<Option<(ExtentId, u64)>, StorageError> {
        let cmd = build_cmd_seal_epoch_only(
            self.stamp_now_ms(),
            stream_id,
            expected_epoch,
            sealed_extent_id,
            end_offset,
            first_timestamp_ms,
            max_timestamp_ms,
            reconciled_extents,
            producer_state,
        );
        self.propose(cmd).await?.into_error_or(|r| match r {
            RaftResponse::SealEpochOnly(opt) => Ok(opt.map(|(eid, off)| (ExtentId(eid), off))),
            other => Err(other),
        })
    }

    pub async fn get_immutable_extents_for_epoch(
        &self,
        stream_id: StreamId,
        epoch: Epoch,
    ) -> Result<Vec<ExtentRow>, StorageError> {
        self.read_linearizable(move |r| r.get_immutable_extents_for_epoch(stream_id, epoch))
            .await
    }

    pub async fn get_latest_immutable_extent_for_epoch(
        &self,
        stream_id: StreamId,
        epoch: Epoch,
    ) -> Result<Option<ExtentRow>, StorageError> {
        self.read_linearizable(move |r| r.get_latest_immutable_extent_for_epoch(stream_id, epoch))
            .await
    }

    pub async fn get_mutable_extent(
        &self,
        stream_id: StreamId,
    ) -> Result<Option<ExtentRow>, StorageError> {
        self.read_linearizable(move |r| r.get_mutable_extent(stream_id))
            .await
    }

    pub async fn get_latest_extent_at_epoch(
        &self,
        stream_id: StreamId,
        epoch: Epoch,
    ) -> Result<Option<ExtentRow>, StorageError> {
        self.read_linearizable(move |r| r.get_latest_extent_at_epoch(stream_id, epoch))
            .await
    }

    pub async fn get_extents(&self, stream_id: StreamId) -> Result<Vec<ExtentRow>, StorageError> {
        self.read_linearizable(move |r| r.get_extents(stream_id))
            .await
    }

    pub async fn get_mutable_extents_on_node(
        &self,
        node_addr: &str,
    ) -> Result<Vec<ExtentRow>, StorageError> {
        let a = node_addr.to_string();
        self.read_linearizable(move |r| r.get_mutable_extents_on_node(&a))
            .await
    }

    pub async fn get_replicas(
        &self,
        stream_id: StreamId,
        epoch: Epoch,
    ) -> Result<Vec<StreamReplicaRow>, StorageError> {
        self.read_linearizable(move |r| r.get_replicas(stream_id, epoch))
            .await
    }

    // ── Discovery & seek ──

    pub(crate) async fn get_replicas_with_node_state(
        &self,
        stream_id: StreamId,
        epoch: Epoch,
    ) -> Result<Vec<(ReplicaDetail, NodeState)>, StorageError> {
        self.read_linearizable(move |r| r.get_replicas_with_node_state(stream_id, epoch))
            .await
    }

    pub async fn get_replicas_with_liveness(
        &self,
        stream_id: StreamId,
        epoch: Epoch,
    ) -> Result<Vec<ReplicaDetail>, StorageError> {
        self.read_linearizable(move |r| r.get_replicas_with_liveness(stream_id, epoch))
            .await
    }

    pub async fn describe_stream_extents(
        &self,
        stream_id: StreamId,
        count: u32,
    ) -> Result<Vec<ExtentInfo>, StorageError> {
        self.read_linearizable(move |r| r.describe_stream_extents(stream_id, count))
            .await
    }

    pub async fn describe_extent(
        &self,
        stream_id: StreamId,
        extent_id: ExtentId,
    ) -> Result<Option<ExtentInfo>, StorageError> {
        self.read_linearizable(move |r| r.describe_extent(stream_id, extent_id))
            .await
    }

    pub async fn seek_extent(
        &self,
        stream_id: StreamId,
        offset: u64,
    ) -> Result<Option<ExtentInfo>, StorageError> {
        self.read_linearizable(move |r| r.seek_extent(stream_id, offset))
            .await
    }

    pub async fn get_stream_epoch_bootstrap(
        &self,
        stream_id: StreamId,
    ) -> Result<crate::metadata::types::EpochBootstrap, StorageError> {
        self.read_linearizable(move |r| r.get_stream_epoch_bootstrap(stream_id))
            .await
    }

    pub async fn get_stream_timestamp_floor_and_trim(
        &self,
        stream_id: StreamId,
    ) -> Result<(u64, u64), StorageError> {
        let b = self.get_stream_epoch_bootstrap(stream_id).await?;
        Ok((b.timestamp_floor_ms, b.trim_offset))
    }

    pub async fn seek_timestamp(
        &self,
        stream_id: StreamId,
        target_ts: u64,
    ) -> Result<Option<SeekTimestampDbResult>, StorageError> {
        self.seek_timestamp_with_hook(stream_id, target_ts, || async {})
            .await
    }

    pub async fn seek_timestamp_with_hook<F, Fut>(
        &self,
        stream_id: StreamId,
        target_ts: u64,
        after_sealed_query: F,
    ) -> Result<Option<SeekTimestampDbResult>, StorageError>
    where
        F: FnOnce() -> Fut,
        Fut: std::future::Future<Output = ()>,
    {
        let (result, invoke_hook) = self
            .read_linearizable(move |r| r.seek_timestamp_snapshot(stream_id, target_ts))
            .await?;
        if invoke_hook {
            after_sealed_query().await;
        }
        Ok(result)
    }

    // ── Progress, flush, reconcile, GC, metrics ──

    pub async fn record_extent_progress(
        &self,
        stream_id: StreamId,
        epoch: Epoch,
        extent_id: ExtentId,
        current_offset: u64,
    ) -> Result<(), StorageError> {
        let entry = ExtentProgressEntry {
            stream_id,
            epoch,
            extent_id,
            current_offset: common::types::Offset(current_offset),
        };
        self.record_extent_progress_batch(&[entry]).await
    }

    pub async fn record_extent_progress_batch(
        &self,
        entries: &[ExtentProgressEntry],
    ) -> Result<(), StorageError> {
        if entries.is_empty() {
            return Ok(());
        }
        let cmd = build_cmd_record_extent_progress_batch(self.stamp_now_ms(), entries);
        self.propose(cmd).await?.into_error_or(|r| match r {
            RaftResponse::Unit => Ok(()),
            other => Err(other),
        })
    }

    #[allow(clippy::too_many_arguments)]
    pub async fn record_extent_flushed(
        &self,
        stream_id: StreamId,
        epoch: Epoch,
        extent_id: ExtentId,
        start_offset: u64,
        end_offset: u64,
        s3_key: Option<&str>,
        first_timestamp_ms: u64,
        max_timestamp_ms: u64,
    ) -> Result<bool, StorageError> {
        let owned_default;
        let eff_key = match s3_key.filter(|k| !k.is_empty()) {
            Some(k) => k,
            None => {
                owned_default = format!("data/{}/{}_{}.dat", stream_id.0, start_offset, end_offset);
                &owned_default
            }
        };
        let cmd = build_cmd_record_extent_flushed(
            self.stamp_now_ms(),
            stream_id,
            epoch,
            extent_id,
            start_offset,
            end_offset,
            eff_key,
            first_timestamp_ms,
            max_timestamp_ms,
        );
        self.propose(cmd).await?.into_error_or(|r| match r {
            RaftResponse::Bool(b) => Ok(b),
            other => Err(other),
        })
    }

    pub async fn reconcile_extents(
        &self,
        stream_id: StreamId,
        epoch: Epoch,
        extents: &[(ExtentId, u64, u64, ExtentState)],
    ) -> Result<(), StorageError> {
        let cmd = build_cmd_reconcile_extents(self.stamp_now_ms(), stream_id, epoch, extents);
        self.propose(cmd).await?.into_error_or(|r| match r {
            RaftResponse::Unit => Ok(()),
            other => Err(other),
        })
    }

    pub async fn prune_expired_metadata(
        &self,
        retention_secs: u64,
        batch_size: u32,
    ) -> Result<MetadataGcStats, StorageError> {
        if retention_secs == 0 || batch_size == 0 {
            return Ok(MetadataGcStats::default());
        }
        let cmd = build_cmd_prune_expired_metadata(self.stamp_now_ms(), retention_secs, batch_size);
        self.propose(cmd).await?.into_error_or(|r| match r {
            RaftResponse::GcStats(s) => Ok(s.into()),
            other => Err(other),
        })
    }

    pub async fn get_inventory_metrics(&self) -> Result<ClusterInventorySnapshot, StorageError> {
        self.read_snap(|r| r.get_inventory_metrics()).await
    }
}
