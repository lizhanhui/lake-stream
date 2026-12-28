use common::errors::StorageError;
use common::types::{Epoch, ExtentId, StreamId};

use super::RaftMetadataBackend;
use super::types::{
    RaftResponse, build_cmd_complete_phase2, build_cmd_mark_ready_if_current,
    build_cmd_note_phase2_failure, build_cmd_record_activation_failure,
    build_cmd_supersede_activation,
};
use crate::metadata::types::{
    EpochTransitionEventRow, EpochTransitionRow, StaleExtentRow, TransitionKind,
};

impl RaftMetadataBackend {
    pub async fn get_transition(
        &self,
        stream_id: StreamId,
        epoch: Epoch,
        kind: TransitionKind,
    ) -> Result<Option<EpochTransitionRow>, StorageError> {
        self.read_linearizable(move |r| r.get_transition(stream_id, epoch, kind))
            .await
    }

    pub async fn get_advance_transition(
        &self,
        stream_id: StreamId,
        epoch: Epoch,
    ) -> Result<Option<EpochTransitionRow>, StorageError> {
        self.get_transition(stream_id, epoch, TransitionKind::Advance)
            .await
    }

    pub async fn get_transition_by_new_extent(
        &self,
        stream_id: StreamId,
        new_extent_id: ExtentId,
    ) -> Result<Option<EpochTransitionRow>, StorageError> {
        self.read_linearizable(move |r| r.get_transition_by_new_extent(stream_id, new_extent_id))
            .await
    }

    pub async fn list_non_terminal_transitions(
        &self,
        limit: u32,
    ) -> Result<Vec<EpochTransitionRow>, StorageError> {
        self.read_linearizable(move |r| r.list_non_terminal_transitions(limit))
            .await
    }

    pub async fn list_transitions_for_stream(
        &self,
        stream_id: StreamId,
        limit: u32,
    ) -> Result<Vec<EpochTransitionRow>, StorageError> {
        self.read_linearizable(move |r| r.list_transitions_for_stream(stream_id, limit))
            .await
    }

    pub async fn get_transition_events(
        &self,
        stream_id: StreamId,
        epoch: Epoch,
        kind: TransitionKind,
        limit: u32,
    ) -> Result<Vec<EpochTransitionEventRow>, StorageError> {
        self.read_linearizable(move |r| r.get_transition_events(stream_id, epoch, kind, limit))
            .await
    }

    pub async fn is_epoch_ready(
        &self,
        stream_id: StreamId,
        epoch: Epoch,
    ) -> Result<bool, StorageError> {
        self.read_linearizable(move |r| r.is_epoch_ready(stream_id, epoch))
            .await
    }

    pub async fn has_seal_only_transition(
        &self,
        stream_id: StreamId,
        epoch: Epoch,
    ) -> Result<bool, StorageError> {
        self.read_linearizable(move |r| r.has_seal_only_transition(stream_id, epoch))
            .await
    }

    pub async fn record_activation_failure(
        &self,
        row: &EpochTransitionRow,
        error: &str,
        reason: &str,
        actor: &str,
    ) -> Result<bool, StorageError> {
        let cmd =
            build_cmd_record_activation_failure(self.stamp_now_ms(), row, error, reason, actor);
        self.propose(cmd).await?.into_error_or(|r| match r {
            RaftResponse::Bool(b) => Ok(b),
            other => Err(other),
        })
    }

    pub async fn supersede_activation(
        &self,
        row: &EpochTransitionRow,
        reason: &str,
        actor: &str,
    ) -> Result<bool, StorageError> {
        let cmd = build_cmd_supersede_activation(self.stamp_now_ms(), row, reason, actor);
        self.propose(cmd).await?.into_error_or(|r| match r {
            RaftResponse::Bool(b) => Ok(b),
            other => Err(other),
        })
    }

    pub async fn mark_ready_if_current(
        &self,
        row: &EpochTransitionRow,
    ) -> Result<bool, StorageError> {
        let cmd = build_cmd_mark_ready_if_current(self.stamp_now_ms(), row);
        self.propose(cmd).await?.into_error_or(|r| match r {
            RaftResponse::Bool(b) => Ok(b),
            other => Err(other),
        })
    }

    pub async fn complete_phase2(&self, row: &EpochTransitionRow) -> Result<bool, StorageError> {
        let cmd = build_cmd_complete_phase2(self.stamp_now_ms(), row);
        self.propose(cmd).await?.into_error_or(|r| match r {
            RaftResponse::Bool(b) => Ok(b),
            other => Err(other),
        })
    }

    pub async fn note_phase2_failure(
        &self,
        row: &EpochTransitionRow,
        error: &str,
    ) -> Result<bool, StorageError> {
        let cmd = build_cmd_note_phase2_failure(self.stamp_now_ms(), row, error);
        self.propose(cmd).await?.into_error_or(|r| match r {
            RaftResponse::Bool(b) => Ok(b),
            other => Err(other),
        })
    }

    pub async fn list_pending_phase2_up_to_epoch(
        &self,
        stream_id: StreamId,
        max_epoch: Epoch,
    ) -> Result<Vec<EpochTransitionRow>, StorageError> {
        self.read_linearizable(move |r| r.list_pending_phase2_up_to_epoch(stream_id, max_epoch))
            .await
    }

    pub async fn get_pending_phase2_for_extent(
        &self,
        stream_id: StreamId,
        prev_extent_id: ExtentId,
    ) -> Result<Option<EpochTransitionRow>, StorageError> {
        self.read_linearizable(move |r| r.get_pending_phase2_for_extent(stream_id, prev_extent_id))
            .await
    }

    pub async fn complete_phase2_for_extent(
        &self,
        stream_id: StreamId,
        prev_extent_id: ExtentId,
    ) -> Result<bool, StorageError> {
        let Some(row) = self
            .get_pending_phase2_for_extent(stream_id, prev_extent_id)
            .await?
        else {
            return Ok(false);
        };
        self.complete_phase2(&row).await
    }

    pub async fn get_commit_pending_extents(&self) -> Result<Vec<StaleExtentRow>, StorageError> {
        self.read_linearizable(|r| r.get_commit_pending_extents())
            .await
    }
}
