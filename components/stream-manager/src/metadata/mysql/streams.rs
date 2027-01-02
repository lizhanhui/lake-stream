use std::collections::HashSet;

use super::DatabaseSnafu;
use common::errors::{InternalSnafu, StorageError, StreamAlreadyExistsSnafu, UnknownStreamSnafu};
use common::types::{
    Epoch, ExtentId, ExtentPolicy, ExtentState, NodeState, StorageClass, StreamId, TimestampType,
};
use snafu::{IntoError, ResultExt};
use sqlx::{Acquire, Row};

use super::{
    AllocatedTransition, EpochBootstrap, EpochTransitionRow, InitialExtentAllocation,
    MySqlMetadataBackend, SealedOnlyStreamInfo, StreamCleanupTargets, StreamRow,
};
use crate::metadata::StreamSpec;
use crate::metadata::types::{ActivationCas, TransitionSpec};

impl MySqlMetadataBackend {
    // ── Stream operations ──

    /// Atomically create a stream, initialize its sequence row, allocate its initial
    /// extent (extent_id = 1), and insert its initial replica set in a single MySQL
    /// transaction.
    ///
    /// If any step fails, the entire transaction rolls back so the unique stream
    /// name is never left orphaned without a usable initial extent.
    pub async fn create_stream_with_initial_extent(
        &self,
        spec: &StreamSpec<'_>,
        start_offset: u64,
        nodes: &[(String, u8)],
        epoch: Epoch,
        initial_activation: super::InitialActivation,
    ) -> Result<(StreamId, ExtentId, Option<super::EpochTransitionRow>), StorageError> {
        let StreamSpec {
            name,
            replication_factor,
            storage_class,
            timestamp_type,
            policy,
        } = *spec;
        if nodes.is_empty() {
            return InternalSnafu {
                message: "create_stream_with_initial_extent: empty node list",
            }
            .fail();
        }

        let mut conn = self.pool.acquire().await.context(DatabaseSnafu {
            message: "acquire connection",
        })?;
        let mut tx = conn.begin().await.context(DatabaseSnafu {
            message: "begin transaction",
        })?;

        let result = sqlx::query(
            "INSERT INTO stream (stream_name, replication_factor, min_extent_capacity, max_extent_capacity, cache_extents, extent_growth_factor, enable_extent_pool, storage_class, timestamp_type, epoch) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
        )
        .bind(name)
        .bind(replication_factor)
        .bind(policy.min_capacity as i32)
        .bind(policy.max_capacity as i32)
        .bind(policy.cache)
        .bind(policy.scale_factor)
        .bind(u8::from(policy.enable_extent_pool))
        .bind(storage_class.as_u8())
        .bind(timestamp_type.as_u8())
        .bind(epoch.0 as i32)
        .execute(&mut *tx)
        .await
        .map_err(|err| {
            if let sqlx::Error::Database(ref db_err) = err
                && db_err.is_unique_violation()
            {
                return StreamAlreadyExistsSnafu {
                    stream_name: name.to_string(),
                }
                .build();
            }
            DatabaseSnafu {
                message: "create_stream",
            }
            .into_error(err)
        })?;

        let stream_id = StreamId(result.last_insert_id() as u32);
        let initial_extent_id = ExtentId(1);

        sqlx::query("INSERT INTO stream_sequence (stream_id, next_extent_id) VALUES (?, 1)")
            .bind(stream_id.0)
            .execute(&mut *tx)
            .await
            .context(DatabaseSnafu {
                message: "init stream_sequence",
            })?;

        sqlx::query(
            "INSERT INTO extent (stream_id, extent_id, start_offset, end_offset, state, epoch) VALUES (?, ?, ?, ?, ?, ?)",
        )
        .bind(stream_id.0)
        .bind(initial_extent_id.0 as i64)
        .bind(start_offset as i64)
        .bind(start_offset as i64)
        .bind(ExtentState::Mutable.as_u8())
        .bind(epoch.0 as i32)
        .execute(&mut *tx)
        .await
        .context(DatabaseSnafu {
            message: "insert initial extent",
        })?;

        for (addr, role) in nodes {
            sqlx::query(
                "INSERT IGNORE INTO stream_replica (stream_id, epoch, node_addr, role, node_incarnation) \
                 VALUES (?, ?, ?, ?, COALESCE((SELECT incarnation_id FROM node WHERE addr = ? AND state = ? LIMIT 1), 0))",
            )
            .bind(stream_id.0)
            .bind(epoch.0 as i32)
            .bind(addr)
            .bind(*role)
            .bind(addr)
            .bind(NodeState::Alive.as_u8())
            .execute(&mut *tx)
            .await
            .context(DatabaseSnafu {
                message: "insert initial stream_replica",
            })?;
        }

        // Initial Advance transition (prev NULL, Phase 2 NotApplicable).
        let spec = TransitionSpec {
            stream_id,
            epoch,
            kind: super::TransitionKind::Advance,
            prev: None,
            new_extent_id: Some(initial_extent_id),
            activation: initial_activation.as_activation_state(),
            phase2: super::Phase2State::NotApplicable,
            actor: "create_stream",
        };
        let transition = Self::insert_transition_tx(&mut tx, &spec).await?;

        tx.commit()
            .await
            .context(DatabaseSnafu { message: "commit" })?;

        Ok((stream_id, initial_extent_id, transition))
    }

    /// Delete a stream and all of its associated metadata in a single transaction.
    /// Used as compensating cleanup if initial Primary registration fails during
    /// `CreateStream`, so the stream name is not left reserved without a live Primary.
    pub async fn delete_stream(&self, stream_id: StreamId) -> Result<(), StorageError> {
        let mut conn = self.pool.acquire().await.context(DatabaseSnafu {
            message: "acquire connection",
        })?;
        let mut tx = conn.begin().await.context(DatabaseSnafu {
            message: "begin transaction",
        })?;

        sqlx::query("DELETE FROM epoch_transition_event WHERE stream_id = ?")
            .bind(stream_id.0)
            .execute(&mut *tx)
            .await
            .context(DatabaseSnafu {
                message: "delete epoch_transition_event",
            })?;
        sqlx::query("DELETE FROM epoch_transition WHERE stream_id = ?")
            .bind(stream_id.0)
            .execute(&mut *tx)
            .await
            .context(DatabaseSnafu {
                message: "delete epoch_transition",
            })?;
        sqlx::query("DELETE FROM stream_replica WHERE stream_id = ?")
            .bind(stream_id.0)
            .execute(&mut *tx)
            .await
            .context(DatabaseSnafu {
                message: "delete stream_replica",
            })?;
        sqlx::query("DELETE FROM extent WHERE stream_id = ?")
            .bind(stream_id.0)
            .execute(&mut *tx)
            .await
            .context(DatabaseSnafu {
                message: "delete extent",
            })?;
        sqlx::query("DELETE FROM stream_sequence WHERE stream_id = ?")
            .bind(stream_id.0)
            .execute(&mut *tx)
            .await
            .context(DatabaseSnafu {
                message: "delete stream_sequence",
            })?;
        sqlx::query("DELETE FROM stream WHERE stream_id = ?")
            .bind(stream_id.0)
            .execute(&mut *tx)
            .await
            .context(DatabaseSnafu {
                message: "delete stream",
            })?;

        tx.commit()
            .await
            .context(DatabaseSnafu { message: "commit" })?;
        Ok(())
    }

    /// Declaratively create a stream specification at `Epoch(0)` with no initial
    /// extent or replica placement yet, and record a `Pending` `Epoch(0)` `Advance`
    /// transition (`new_extent_id = None`) for the reconciler to place and activate.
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
        if common::topic_fence::is_topic_stream_name(name) && topic_token.is_none() {
            return InternalSnafu {
                message: "reserved t/ stream creation requires a topic provisioning token",
            }
            .fail();
        }
        let mut conn = self.pool.acquire().await.context(DatabaseSnafu {
            message: "acquire connection",
        })?;
        if let Some(tok) = topic_token {
            // Ensure fence row exists outside or before locking FOR SHARE so concurrent
            // creates never deadlock on S->X upgrade while still serializing with CloseTopicCreates.
            sqlx::query(
                "INSERT IGNORE INTO topic_create_fence (namespace_id, closed_prefix, intervals_json)
                 VALUES (?, 0, '[]')",
            )
            .bind(tok.namespace_id.as_slice())
            .execute(&mut *conn)
            .await
            .context(DatabaseSnafu {
                message: "ensure topic_create_fence row",
            })?;
        }
        let mut tx = conn.begin().await.context(DatabaseSnafu {
            message: "begin transaction",
        })?;

        if let Some(tok) = topic_token {
            let fence_row = sqlx::query(
                "SELECT closed_prefix, intervals_json FROM topic_create_fence
                 WHERE namespace_id = ? FOR SHARE",
            )
            .bind(tok.namespace_id.as_slice())
            .fetch_one(&mut *tx)
            .await
            .context(DatabaseSnafu {
                message: "lock topic_create_fence FOR SHARE",
            })?;
            let closed_prefix: u64 = fence_row.get("closed_prefix");
            let intervals_raw: Vec<u8> = fence_row.get("intervals_json");
            let intervals: Vec<(u64, u64)> =
                serde_json::from_slice(&intervals_raw).unwrap_or_default();
            let set = common::topic_fence::ClosedSeqSet {
                closed_prefix,
                intervals,
            };
            if set.contains(tok.provision_seq) {
                let _ = tx.rollback().await;
                return InternalSnafu {
                    message: format!("topic provisioning token {} is closed", tok.provision_seq),
                }
                .fail();
            }
        }

        let ns_opt: Option<&[u8]> = topic_token.as_ref().map(|t| t.namespace_id.as_slice());
        let seq_val: u64 = topic_token.map_or(0, |t| t.provision_seq);
        let result = sqlx::query(
            "INSERT INTO stream (stream_name, replication_factor, min_extent_capacity, max_extent_capacity, cache_extents, extent_growth_factor, enable_extent_pool, storage_class, timestamp_type, epoch, writer_token, topic_namespace_id, topic_provision_seq) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, 0, ?, ?, ?)",
        )
        .bind(name)
        .bind(replication_factor)
        .bind(policy.min_capacity as i32)
        .bind(policy.max_capacity as i32)
        .bind(policy.cache)
        .bind(policy.scale_factor)
        .bind(u8::from(policy.enable_extent_pool))
        .bind(storage_class.as_u8())
        .bind(timestamp_type.as_u8())
        .bind(writer_token)
        .bind(ns_opt)
        .bind(seq_val)
        .execute(&mut *tx)
        .await
        .map_err(|err| {
            if let sqlx::Error::Database(ref db_err) = err
                && db_err.is_unique_violation()
            {
                return StreamAlreadyExistsSnafu {
                    stream_name: name.to_string(),
                }
                .build();
            }
            DatabaseSnafu {
                message: "create_stream",
            }
            .into_error(err)
        })?;

        let stream_id = StreamId(result.last_insert_id() as u32);

        sqlx::query("INSERT INTO stream_sequence (stream_id, next_extent_id) VALUES (?, 0)")
            .bind(stream_id.0)
            .execute(&mut *tx)
            .await
            .context(DatabaseSnafu {
                message: "init stream_sequence",
            })?;

        let spec = TransitionSpec {
            stream_id,
            epoch: Epoch(0),
            kind: super::TransitionKind::Advance,
            prev: None,
            new_extent_id: None,
            activation: super::ActivationState::Pending,
            phase2: super::Phase2State::NotApplicable,
            actor: "create_stream",
        };
        let transition = Self::insert_transition_tx(&mut tx, &spec)
            .await?
            .ok_or_else(|| {
                InternalSnafu {
                    message: format!("failed to insert Epoch(0) transition for stream {stream_id}"),
                }
                .build()
            })?;

        tx.commit()
            .await
            .context(DatabaseSnafu { message: "commit" })?;

        Ok((stream_id, transition))
    }

    /// Atomically place a declaratively created stream's initial extent
    /// (`Epoch(0) -> Epoch(1)`, `ExtentId(1)`, `start_offset = 0`) and supersede
    /// its `Epoch(0)` placement transition.
    pub async fn allocate_initial_extent(
        &self,
        stream_id: StreamId,
        nodes: &[(String, u8)],
    ) -> Result<InitialExtentAllocation, StorageError> {
        if nodes.is_empty() {
            return InternalSnafu {
                message: "allocate_initial_extent: empty node list",
            }
            .fail();
        }

        let mut conn = self.pool.acquire().await.context(DatabaseSnafu {
            message: "allocate_initial_extent acquire",
        })?;
        let mut tx = conn.begin().await.context(DatabaseSnafu {
            message: "allocate_initial_extent begin",
        })?;

        let stream_row = sqlx::query(
            "SELECT epoch, trim_offset, producer_state, writer_token FROM stream WHERE stream_id = ? FOR UPDATE",
        )
        .bind(stream_id.0)
        .fetch_optional(&mut *tx)
        .await
        .context(DatabaseSnafu {
            message: "allocate_initial_extent lock stream",
        })?;
        let Some(stream_row) = stream_row else {
            tx.commit().await.context(DatabaseSnafu {
                message: "allocate_initial_extent commit",
            })?;
            return UnknownStreamSnafu { stream_id }.fail();
        };
        let current_epoch = Epoch(stream_row.get::<i32, _>("epoch") as u32);
        if current_epoch != Epoch(0) {
            tx.commit().await.context(DatabaseSnafu {
                message: "allocate_initial_extent commit",
            })?;
            return Ok(InitialExtentAllocation::AlreadyAllocated { current_epoch });
        }

        if let Some(old) =
            Self::lock_transition_tx(&mut tx, stream_id, Epoch(0), super::TransitionKind::Advance)
                .await?
        {
            if old.activation != super::ActivationState::Pending || old.new_extent_id.is_some() {
                tx.commit().await.context(DatabaseSnafu {
                    message: "allocate_initial_extent commit",
                })?;
                return Ok(InitialExtentAllocation::AlreadyAllocated { current_epoch });
            }
            let cas = ActivationCas {
                to: super::ActivationState::Superseded,
                owner: Some(None),
                last_error: None,
                register_attempt_inc: 0,
                reason: "initial_extent_allocated",
                actor: "allocate_initial_extent",
            };
            Self::apply_activation_cas_tx(&mut tx, &old, &cas).await?;
        }

        let new_epoch = Epoch(1);
        let initial_extent_id = ExtentId(1);
        let trim_offset = stream_row.get::<u64, _>("trim_offset");
        let producer_state = stream_row
            .get::<Option<Vec<u8>>, _>("producer_state")
            .filter(|v| !v.is_empty())
            .map(bytes::Bytes::from);

        sqlx::query("UPDATE stream SET epoch = 1 WHERE stream_id = ?")
            .bind(stream_id.0)
            .execute(&mut *tx)
            .await
            .context(DatabaseSnafu {
                message: "allocate_initial_extent update stream epoch",
            })?;

        sqlx::query(
            "INSERT INTO stream_sequence (stream_id, next_extent_id) VALUES (?, 1) \
             ON DUPLICATE KEY UPDATE next_extent_id = GREATEST(next_extent_id, 1)",
        )
        .bind(stream_id.0)
        .execute(&mut *tx)
        .await
        .context(DatabaseSnafu {
            message: "allocate_initial_extent update stream_sequence",
        })?;

        sqlx::query(
            "INSERT INTO extent (stream_id, extent_id, start_offset, end_offset, state, epoch) VALUES (?, ?, 0, 0, ?, 1)",
        )
        .bind(stream_id.0)
        .bind(initial_extent_id.0 as i64)
        .bind(ExtentState::Mutable.as_u8())
        .execute(&mut *tx)
        .await
        .context(DatabaseSnafu {
            message: "allocate_initial_extent insert extent",
        })?;

        for (addr, role) in nodes {
            sqlx::query(
                "INSERT IGNORE INTO stream_replica (stream_id, epoch, node_addr, role, node_incarnation) \
                 VALUES (?, 1, ?, ?, COALESCE((SELECT incarnation_id FROM node WHERE addr = ? AND state IN (?, ?) LIMIT 1), 0))",
            )
            .bind(stream_id.0)
            .bind(addr)
            .bind(*role)
            .bind(addr)
            .bind(NodeState::Alive.as_u8())
            .bind(NodeState::Draining.as_u8())
            .execute(&mut *tx)
            .await
            .context(DatabaseSnafu {
                message: "allocate_initial_extent insert stream_replica",
            })?;
        }

        let spec = TransitionSpec {
            stream_id,
            epoch: new_epoch,
            kind: super::TransitionKind::Advance,
            prev: None,
            new_extent_id: Some(initial_extent_id),
            activation: super::ActivationState::Pending,
            phase2: super::Phase2State::NotApplicable,
            actor: "allocate_initial_extent",
        };
        let transition = Self::insert_transition_tx(&mut tx, &spec)
            .await?
            .ok_or_else(|| {
                InternalSnafu {
                    message: format!("failed to insert Epoch(1) transition for stream {stream_id}"),
                }
                .build()
            })?;

        let writer_token = stream_row.get::<u64, _>("writer_token");
        tx.commit().await.context(DatabaseSnafu {
            message: "allocate_initial_extent commit",
        })?;

        Ok(InitialExtentAllocation::Allocated {
            epoch: new_epoch,
            extent_id: initial_extent_id,
            allocated: Box::new(AllocatedTransition {
                transition,
                bootstrap: EpochBootstrap {
                    timestamp_floor_ms: 0,
                    trim_offset,
                    producer_state,
                    writer_token,
                },
            }),
        })
    }

    /// Collect all live replica addresses across any epoch (including never-Ready
    /// `Pending` epochs) and all flushed S3 keys for `DeleteStream`.
    pub async fn get_stream_cleanup_targets(
        &self,
        stream_id: StreamId,
    ) -> Result<StreamCleanupTargets, StorageError> {
        let key_rows = sqlx::query(
            "SELECT DISTINCT s3_key FROM extent \
             WHERE stream_id = ? AND s3_key IS NOT NULL AND s3_key != ''",
        )
        .bind(stream_id.0)
        .fetch_all(&self.pool)
        .await
        .context(DatabaseSnafu {
            message: "get_stream_cleanup_targets (s3_keys)",
        })?;
        let s3_keys: Vec<String> = key_rows
            .into_iter()
            .filter_map(|r| r.get::<Option<String>, _>("s3_key"))
            .filter(|k| !k.is_empty())
            .collect();

        let rep_rows = sqlx::query(
            "SELECT DISTINCT r.node_addr, r.node_incarnation, \
                    COALESCE(n.state, 0) AS node_state, \
                    n.incarnation_id AS current_incarnation \
             FROM stream_replica r \
             LEFT JOIN node n ON r.node_addr = n.addr AND n.state IN (?, ?) \
             WHERE r.stream_id = ?",
        )
        .bind(NodeState::Alive.as_u8())
        .bind(NodeState::Draining.as_u8())
        .bind(stream_id.0)
        .fetch_all(&self.pool)
        .await
        .context(DatabaseSnafu {
            message: "get_stream_cleanup_targets (replicas)",
        })?;

        let mut alive_replica_addrs = Vec::new();
        let mut seen = HashSet::new();
        for r in rep_rows {
            let state_val = r.get::<i8, _>("node_state") as u8;
            let node_state = NodeState::from_u8(state_val).unwrap_or(NodeState::Unspecified);
            let replica_inc = r.get::<u64, _>("node_incarnation");
            let current_inc = r.get::<Option<u64>, _>("current_incarnation").unwrap_or(0);
            let incarnation_matches = replica_inc == 0 || replica_inc == current_inc;
            if matches!(node_state, NodeState::Alive | NodeState::Draining) && incarnation_matches {
                let addr: String = r.get("node_addr");
                if seen.insert(addr.clone()) {
                    alive_replica_addrs.push(addr);
                }
            }
        }

        Ok(StreamCleanupTargets {
            alive_replica_addrs,
            s3_keys,
        })
    }

    /// Idempotently close `(namespace_id, provision_seq)` in `topic_create_fence` under `FOR UPDATE`.
    pub async fn close_topic_creates(
        &self,
        namespace_id: [u8; 16],
        provision_seq: u64,
    ) -> Result<(), StorageError> {
        if provision_seq == 0 {
            return InternalSnafu {
                message: "provision_seq must be >= 1",
            }
            .fail();
        }
        let mut conn = self.pool.acquire().await.context(DatabaseSnafu {
            message: "acquire connection for close_topic_creates",
        })?;
        sqlx::query(
            "INSERT IGNORE INTO topic_create_fence (namespace_id, closed_prefix, intervals_json)
             VALUES (?, 0, '[]')",
        )
        .bind(namespace_id.as_slice())
        .execute(&mut *conn)
        .await
        .context(DatabaseSnafu {
            message: "ensure topic_create_fence row",
        })?;
        let mut tx = conn.begin().await.context(DatabaseSnafu {
            message: "begin close_topic_creates tx",
        })?;
        let row = sqlx::query(
            "SELECT closed_prefix, intervals_json FROM topic_create_fence
             WHERE namespace_id = ? FOR UPDATE",
        )
        .bind(namespace_id.as_slice())
        .fetch_one(&mut *tx)
        .await
        .context(DatabaseSnafu {
            message: "lock topic_create_fence FOR UPDATE",
        })?;
        let closed_prefix: u64 = row.get("closed_prefix");
        let intervals_raw: Vec<u8> = row.get("intervals_json");
        let intervals: Vec<(u64, u64)> = serde_json::from_slice(&intervals_raw).unwrap_or_default();
        let mut set = common::topic_fence::ClosedSeqSet {
            closed_prefix,
            intervals,
        };
        if set.insert(provision_seq) {
            let encoded = serde_json::to_vec(&set.intervals).unwrap_or_else(|_| b"[]".to_vec());
            sqlx::query(
                "UPDATE topic_create_fence SET closed_prefix = ?, intervals_json = ?
                 WHERE namespace_id = ?",
            )
            .bind(set.closed_prefix)
            .bind(&encoded)
            .bind(namespace_id.as_slice())
            .execute(&mut *tx)
            .await
            .context(DatabaseSnafu {
                message: "update topic_create_fence",
            })?;
        }
        tx.commit().await.context(DatabaseSnafu {
            message: "commit close_topic_creates",
        })?;
        Ok(())
    }

    /// Get a stream by ID.
    pub async fn get_stream(&self, id: StreamId) -> Result<Option<StreamRow>, StorageError> {
        let row = sqlx::query(
            "SELECT stream_id, stream_name, replication_factor, min_extent_capacity, max_extent_capacity, cache_extents, extent_growth_factor, enable_extent_pool, storage_class, timestamp_type, trim_offset, writer_token, wal_data_loss, last_fenced_prev_epoch, last_fenced_sealed_epoch, last_fenced_committed_end, topic_namespace_id, topic_provision_seq FROM stream WHERE stream_id = ?",
        )
        .bind(id.0 as i64)
        .fetch_optional(&self.pool)
        .await
        .context(DatabaseSnafu { message: "get_stream" })?;

        Ok(row.map(|r| decode_stream_row(&r)))
    }

    /// Get a stream by name.
    pub async fn get_stream_by_name(&self, name: &str) -> Result<Option<StreamRow>, StorageError> {
        let row = sqlx::query(
            "SELECT stream_id, stream_name, replication_factor, min_extent_capacity, max_extent_capacity, cache_extents, extent_growth_factor, enable_extent_pool, storage_class, timestamp_type, trim_offset, writer_token, wal_data_loss, last_fenced_prev_epoch, last_fenced_sealed_epoch, last_fenced_committed_end, topic_namespace_id, topic_provision_seq FROM stream WHERE stream_name = ?",
        )
        .bind(name)
        .fetch_optional(&self.pool)
        .await
        .context(DatabaseSnafu {
            message: "get_stream_by_name",
        })?;

        Ok(row.map(|r| decode_stream_row(&r)))
    }

    /// Get all streams that have at least one active extent.
    /// Used during SM startup reconciliation to discover streams that may have
    /// extents created autonomously by ENs during SM downtime.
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

    /// Get all streams that have at least one active extent, along with each
    /// stream's configured `replication_factor` in a single query (`R2-7`).
    pub async fn get_streams_with_mutable_extents_and_rf(
        &self,
    ) -> Result<Vec<(StreamId, Epoch, u8)>, StorageError> {
        let rows = sqlx::query(
            "SELECT DISTINCT e.stream_id, s.epoch, s.replication_factor \
             FROM extent e \
             INNER JOIN stream s ON e.stream_id = s.stream_id \
             WHERE e.state = ?",
        )
        .bind(ExtentState::Mutable.as_u8())
        .fetch_all(&self.pool)
        .await
        .context(DatabaseSnafu {
            message: "get_streams_with_mutable_extents_and_rf",
        })?;

        Ok(rows
            .into_iter()
            .map(|r| {
                (
                    StreamId(r.get::<u32, _>("stream_id")),
                    Epoch(r.get::<i32, _>("epoch") as u32),
                    r.get::<u8, _>("replication_factor"),
                )
            })
            .collect())
    }

    /// Get all streams that currently have NO `Active` extent (e.g., after a
    /// `Panic` `seal_epoch_only`, graceful `SIGTERM` `SealedOnly` flush on
    /// `N = 2, RF = 2`, or healthy Primary backpressure seal), along with
    /// `epoch_sealed`, `has_immutable_s3`, and `last_activity_age_secs`.
    pub async fn get_streams_without_mutable_extent(
        &self,
    ) -> Result<Vec<SealedOnlyStreamInfo>, StorageError> {
        let rows = sqlx::query(
            "SELECT s.stream_id, s.epoch, s.replication_factor, \
                    EXISTS (SELECT 1 FROM epoch_transition t \
                            WHERE t.stream_id = s.stream_id AND t.epoch = s.epoch AND t.kind = 1) AS epoch_sealed, \
                    (s.storage_class IN (1, 2) AND EXISTS ( \
                        SELECT 1 FROM extent es \
                        WHERE es.stream_id = s.stream_id AND es.state = ? \
                    )) AS has_immutable_s3, \
                    TIMESTAMPDIFF( \
                        SECOND, \
                        COALESCE( \
                            (SELECT MAX(GREATEST(COALESCE(ea.immutable_at, ea.created_at), COALESCE(ea.flushed_at, ea.created_at))) \
                             FROM extent ea \
                             WHERE ea.stream_id = s.stream_id), \
                            s.updated_at \
                        ), \
                        NOW(3) \
                    ) AS last_activity_age_secs \
             FROM stream s \
             WHERE s.epoch > 0 AND NOT EXISTS ( \
                 SELECT 1 FROM extent e \
                 WHERE e.stream_id = s.stream_id AND e.state = ? \
             ) \
             ORDER BY s.stream_id ASC",
        )
        .bind(ExtentState::Immutable.as_u8())
        .bind(ExtentState::Mutable.as_u8())
        .fetch_all(&self.pool)
        .await
        .context(DatabaseSnafu {
            message: "get_streams_without_mutable_extent",
        })?;

        Ok(rows
            .into_iter()
            .map(|r| SealedOnlyStreamInfo {
                stream_id: StreamId(r.get::<u32, _>("stream_id")),
                epoch: Epoch(r.get::<i32, _>("epoch") as u32),
                replication_factor: r.get::<u8, _>("replication_factor"),
                epoch_sealed: r.get::<i64, _>("epoch_sealed") != 0,
                has_immutable_s3: r.get::<i64, _>("has_immutable_s3") != 0,
                last_activity_age_secs: r
                    .try_get::<Option<i64>, _>("last_activity_age_secs")
                    .ok()
                    .flatten()
                    .unwrap_or(0)
                    .max(0),
            })
            .collect())
    }

    /// Returns `true` if `stream_id` has any unflushed `Sealed` extent at `epoch`.
    pub async fn has_unflushed_immutable_extents_at_epoch(
        &self,
        stream_id: StreamId,
        epoch: Epoch,
    ) -> Result<bool, StorageError> {
        let row = sqlx::query(
            "SELECT EXISTS ( \
                 SELECT 1 FROM extent \
                 WHERE stream_id = ? AND epoch = ? AND state = ? \
             ) AS has_sealed",
        )
        .bind(stream_id.0)
        .bind(epoch.0 as i32)
        .bind(ExtentState::Immutable.as_u8())
        .fetch_one(&self.pool)
        .await
        .context(DatabaseSnafu {
            message: "has_unflushed_immutable_extents_at_epoch",
        })?;
        Ok(row.get::<i64, _>("has_sealed") != 0)
    }

    /// Return the maximum recorded `max_timestamp` across `Sealed`/`Flushed`
    /// extents of `stream_id` at or before `epoch` so reopening an empty
    /// `Flushed` tail extent preserves cross-epoch timestamp monotonicity.
    pub async fn get_max_timestamp_at_or_before_epoch(
        &self,
        stream_id: StreamId,
        epoch: Epoch,
    ) -> Result<u64, StorageError> {
        let row = sqlx::query(
            "SELECT MAX(max_timestamp) AS max_ts \
             FROM extent \
             WHERE stream_id = ? AND epoch <= ? AND state IN (?, ?)",
        )
        .bind(stream_id.0)
        .bind(epoch.0 as i32)
        .bind(ExtentState::Immutable.as_u8())
        .bind(ExtentState::Flushed.as_u8())
        .fetch_one(&self.pool)
        .await
        .context(DatabaseSnafu {
            message: "get_max_timestamp_at_or_before_epoch",
        })?;
        Ok(row
            .try_get::<Option<u64>, _>("max_ts")
            .ok()
            .flatten()
            .unwrap_or(0))
    }

    /// Get the replication factor for a stream.
    pub async fn get_stream_replication_factor(
        &self,
        stream_id: StreamId,
    ) -> Result<u8, StorageError> {
        let row = sqlx::query("SELECT replication_factor FROM stream WHERE stream_id = ?")
            .bind(stream_id.0)
            .fetch_one(&self.pool)
            .await
            .context(DatabaseSnafu {
                message: "get_stream_replication_factor",
            })?;

        Ok(row.get::<u8, _>("replication_factor"))
    }

    /// Get the cache_extents (max extents to retain in memory) for a stream.
    pub async fn get_stream_cache_extents(&self, stream_id: StreamId) -> Result<u16, StorageError> {
        let row = sqlx::query("SELECT cache_extents FROM stream WHERE stream_id = ?")
            .bind(stream_id.0)
            .fetch_one(&self.pool)
            .await
            .context(DatabaseSnafu {
                message: "get_stream_cache_extents",
            })?;

        Ok(row.get::<u16, _>("cache_extents"))
    }

    /// Get the min and max extent capacity bounds for a stream.
    pub async fn get_stream_capacity_bounds(
        &self,
        stream_id: StreamId,
    ) -> Result<(u32, u32), StorageError> {
        let row = sqlx::query(
            "SELECT min_extent_capacity, max_extent_capacity FROM stream WHERE stream_id = ?",
        )
        .bind(stream_id.0)
        .fetch_one(&self.pool)
        .await
        .context(DatabaseSnafu {
            message: "get_stream_capacity_bounds",
        })?;

        let min = row.get::<i32, _>("min_extent_capacity") as u32;
        let max = row.get::<i32, _>("max_extent_capacity") as u32;
        Ok((min, max))
    }

    /// Get the extent growth factor for a stream.
    pub async fn get_stream_growth_factor(&self, stream_id: StreamId) -> Result<u8, StorageError> {
        let row = sqlx::query("SELECT extent_growth_factor FROM stream WHERE stream_id = ?")
            .bind(stream_id.0)
            .fetch_one(&self.pool)
            .await
            .context(DatabaseSnafu {
                message: "get_stream_growth_factor",
            })?;

        Ok(row.get::<u8, _>("extent_growth_factor"))
    }
}

fn decode_stream_row(r: &sqlx::mysql::MySqlRow) -> StreamRow {
    let ns_opt: Option<Vec<u8>> = r.try_get("topic_namespace_id").ok().flatten();
    let seq: u64 = r.try_get("topic_provision_seq").unwrap_or(0);
    let topic_token = ns_opt.and_then(|bytes| {
        let arr: [u8; 16] = bytes.try_into().ok()?;
        (seq > 0).then_some(common::topic_fence::TopicCreateToken {
            namespace_id: arr,
            provision_seq: seq,
        })
    });
    StreamRow {
        stream_id: StreamId(r.get::<u32, _>("stream_id")),
        stream_name: r.get("stream_name"),
        replication_factor: r.get::<u8, _>("replication_factor"),
        min_extent_capacity: r.get::<i32, _>("min_extent_capacity") as u32,
        max_extent_capacity: r.get::<i32, _>("max_extent_capacity") as u32,
        cache_extents: r.get::<u16, _>("cache_extents"),
        extent_growth_factor: r.get::<u8, _>("extent_growth_factor"),
        enable_extent_pool: r.get::<u8, _>("enable_extent_pool") != 0,
        storage_class: StorageClass::from_u8(r.get::<u8, _>("storage_class"))
            .unwrap_or(StorageClass::S3),
        timestamp_type: TimestampType::from_u8(r.get::<u8, _>("timestamp_type"))
            .unwrap_or(TimestampType::LogAppendTime),
        trim_offset: r.get::<u64, _>("trim_offset"),
        writer_token: r.get::<u64, _>("writer_token"),
        wal_data_loss: r.get::<u8, _>("wal_data_loss") != 0,
        last_fenced_prev_epoch: r.get::<u32, _>("last_fenced_prev_epoch"),
        last_fenced_sealed_epoch: r.get::<u32, _>("last_fenced_sealed_epoch"),
        last_fenced_committed_end: r.get::<u64, _>("last_fenced_committed_end"),
        topic_token,
    }
}
