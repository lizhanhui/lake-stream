use common::errors::StorageError;
use common::types::{Epoch, ExtentId, ExtentPolicy, StorageClass, StreamId, TimestampType};

use super::RaftMetadataBackend;
use super::types::{
    RaftResponse, build_cmd_allocate_initial_extent, build_cmd_create_stream,
    build_cmd_declare_stream, build_cmd_delete_stream,
};
use crate::metadata::StreamSpec;
use crate::metadata::types::{
    EpochTransitionRow, InitialActivation, InitialExtentAllocation, StreamCleanupTargets, StreamRow,
};

impl RaftMetadataBackend {
    pub async fn create_stream_with_initial_extent(
        &self,
        spec: &StreamSpec<'_>,
        start_offset: u64,
        nodes: &[(String, u8)],
        epoch: Epoch,
        initial_activation: InitialActivation,
    ) -> Result<(StreamId, ExtentId, Option<EpochTransitionRow>), StorageError> {
        let cmd = build_cmd_create_stream(
            self.stamp_now_ms(),
            spec,
            start_offset,
            nodes,
            epoch,
            initial_activation.is_ready(),
            0,
        );
        self.propose(cmd).await?.into_error_or(|r| match r {
            RaftResponse::StreamCreated {
                stream_id,
                extent_id,
                transition,
            } => Ok((
                StreamId(stream_id),
                ExtentId(extent_id),
                transition.map(|w| (*w).into()),
            )),
            other => Err(other),
        })
    }

    #[allow(clippy::too_many_arguments)]
    pub async fn create_stream(
        &self,
        name: &str,
        replication_factor: u8,
        storage_class: StorageClass,
        timestamp_type: TimestampType,
        policy: ExtentPolicy,
        writer_token: u64,
        topic_token: Option<common::topic_fence::TopicCreateToken>,
    ) -> Result<(StreamId, EpochTransitionRow), StorageError> {
        let spec = StreamSpec {
            name,
            replication_factor,
            storage_class,
            timestamp_type,
            policy,
        };
        let cmd = build_cmd_declare_stream(self.stamp_now_ms(), &spec, writer_token, topic_token);
        self.propose(cmd).await?.into_error_or(|r| match r {
            RaftResponse::StreamDeclared {
                stream_id,
                transition,
            } => Ok((StreamId(stream_id), (*transition).into())),
            other => Err(other),
        })
    }

    pub async fn close_topic_creates(
        &self,
        namespace_id: [u8; 16],
        provision_seq: u64,
    ) -> Result<(), StorageError> {
        let cmd = super::types::build_cmd_close_topic_creates(
            self.stamp_now_ms(),
            namespace_id,
            provision_seq,
        );
        self.propose(cmd).await?.into_error_or(|r| match r {
            RaftResponse::Unit => Ok(()),
            other => Err(other),
        })
    }

    pub async fn allocate_initial_extent(
        &self,
        stream_id: StreamId,
        nodes: &[(String, u8)],
    ) -> Result<InitialExtentAllocation, StorageError> {
        let cmd = build_cmd_allocate_initial_extent(self.stamp_now_ms(), stream_id, nodes);
        self.propose(cmd).await?.into_error_or(|r| match r {
            RaftResponse::InitialExtentAllocated(w) => Ok(w.into()),
            other => Err(other),
        })
    }

    pub async fn delete_stream(&self, stream_id: StreamId) -> Result<(), StorageError> {
        let cmd = build_cmd_delete_stream(self.stamp_now_ms(), stream_id);
        self.propose(cmd).await?.into_error_or(|r| match r {
            RaftResponse::Unit => Ok(()),
            other => Err(other),
        })
    }

    pub async fn get_stream_cleanup_targets(
        &self,
        stream_id: StreamId,
    ) -> Result<StreamCleanupTargets, StorageError> {
        self.read_linearizable(move |r| r.get_stream_cleanup_targets(stream_id))
            .await
    }

    pub async fn get_stream(&self, id: StreamId) -> Result<Option<StreamRow>, StorageError> {
        self.read_linearizable(move |r| r.get_stream(id)).await
    }

    pub async fn get_stream_by_name(&self, name: &str) -> Result<Option<StreamRow>, StorageError> {
        let name = name.to_string();
        self.read_linearizable(move |r| r.get_stream_by_name(&name))
            .await
    }

    pub async fn get_streams_with_mutable_extents(
        &self,
    ) -> Result<Vec<(StreamId, Epoch)>, StorageError> {
        Ok(self
            .get_streams_with_mutable_extents_and_rf()
            .await?
            .into_iter()
            .map(|(sid, ep, _)| (sid, ep))
            .collect())
    }

    pub async fn get_streams_with_mutable_extents_and_rf(
        &self,
    ) -> Result<Vec<(StreamId, Epoch, u8)>, StorageError> {
        self.read_linearizable(|r| r.get_streams_with_mutable_extents_and_rf())
            .await
    }

    pub async fn get_streams_without_mutable_extent(
        &self,
    ) -> Result<Vec<crate::metadata::SealedOnlyStreamInfo>, StorageError> {
        self.read_linearizable(|r| r.get_streams_without_mutable_extent())
            .await
    }

    pub async fn has_unflushed_immutable_extents_at_epoch(
        &self,
        stream_id: StreamId,
        epoch: Epoch,
    ) -> Result<bool, StorageError> {
        self.read_linearizable(move |r| {
            r.has_unflushed_immutable_extents_at_epoch(stream_id, epoch)
        })
        .await
    }

    pub async fn get_max_timestamp_at_or_before_epoch(
        &self,
        stream_id: StreamId,
        epoch: Epoch,
    ) -> Result<u64, StorageError> {
        self.read_linearizable(move |r| r.get_max_timestamp_at_or_before_epoch(stream_id, epoch))
            .await
    }

    pub async fn get_stream_replication_factor(
        &self,
        stream_id: StreamId,
    ) -> Result<u8, StorageError> {
        self.read_linearizable(move |r| r.get_stream_replication_factor(stream_id))
            .await
    }

    pub async fn get_stream_cache_extents(&self, stream_id: StreamId) -> Result<u16, StorageError> {
        self.read_linearizable(move |r| r.get_stream_cache_extents(stream_id))
            .await
    }

    pub async fn get_stream_capacity_bounds(
        &self,
        stream_id: StreamId,
    ) -> Result<(u32, u32), StorageError> {
        self.read_linearizable(move |r| r.get_stream_capacity_bounds(stream_id))
            .await
    }

    pub async fn get_stream_growth_factor(&self, stream_id: StreamId) -> Result<u8, StorageError> {
        self.read_linearizable(move |r| r.get_stream_growth_factor(stream_id))
            .await
    }

    pub async fn get_stream_epoch(&self, stream_id: StreamId) -> Result<Epoch, StorageError> {
        self.read_linearizable(move |r| r.get_stream_epoch(stream_id))
            .await
    }
}
