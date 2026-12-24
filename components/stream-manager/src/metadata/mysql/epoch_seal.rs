use common::errors::{DatabaseSnafu, InternalSnafu, StorageError};
use common::types::{Epoch, ExtentId, ExtentState, NodeState, StreamId};
use snafu::ResultExt;
use sqlx::{Acquire, Row};

use super::{
    ActivationState, AllocatedTransition, EpochBootstrap, EpochSealResult, ExtentRow,
    InitialActivation, MySqlMetadataBackend, StreamReplicaRow,
};

impl MySqlMetadataBackend {
    // ── Extent operations ──

    /// Atomically fence the expected stream epoch, bump it by 1, reconcile any
    /// autonomous predecessor/sealed extents, seal the target extent (plus any
    /// other active extent at `expected_epoch`), allocate a successor extent at
    /// `new_epoch`, and insert its replica set in a single MySQL transaction.
    ///
    /// Performing reconciliation inside this transaction guarantees that a DB
    /// failure rolls back the epoch bump rather than leaving permanent metadata
    /// gaps (ISSUE3-002).
    ///
    /// If another caller already advanced `stream.epoch` past `expected_epoch`,
    /// no rows are modified and `EpochSealResult::EpochAlreadyAdvanced` is returned.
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
        producer_state: &common::producer_state::ProducerStateUpdate,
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

    /// Atomically replace a never-activated epoch (`activation == Pending`) with
    /// a fresh successor epoch at `start_offset`.
    ///
    /// Checks the `Advance` transition's activation state under `FOR UPDATE`
    /// after locking the `stream` row (same lock order as the transition CAS
    /// methods). If the transition already reached `Ready`, returns
    /// `EpochSealResult::ExtentAlreadyReady` without modifying any rows so no
    /// acknowledged writes on `expected_epoch` can ever be truncated.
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
            &common::producer_state::ProducerStateUpdate::Preserve,
            true,
            InitialActivation::Pending,
            None,
            crate::metadata::types::WalFenceCommit::default(),
        )
        .await
    }

    /// Upsert one reconciled autonomous predecessor/sealed extent inside an open
    /// MySQL transaction without ever regressing `Flushed -> Sealed`.
    #[allow(clippy::too_many_arguments)]
    pub(super) async fn upsert_reconciled_extent_tx(
        tx: &mut sqlx::Transaction<'_, sqlx::MySql>,
        stream_id: StreamId,
        expected_epoch: Epoch,
        extent_id: ExtentId,
        start_offset: u64,
        end_offset: u64,
        first_timestamp_ms: u64,
        max_timestamp_ms: u64,
        context_msg: &'static str,
    ) -> Result<(), StorageError> {
        let (eff_min_ts, eff_max_ts) = if end_offset > start_offset {
            (first_timestamp_ms, max_timestamp_ms)
        } else {
            (0, 0)
        };
        sqlx::query(
            "INSERT INTO extent (stream_id, extent_id, start_offset, end_offset, first_timestamp, max_timestamp, state, epoch, immutable_at) \
             VALUES (?, ?, ?, ?, ?, ?, ?, ?, NOW(3)) \
             ON DUPLICATE KEY UPDATE \
               start_offset = IF(VALUES(start_offset) > 0, VALUES(start_offset), start_offset), \
               end_offset = IF(state = ?, end_offset, GREATEST(start_offset, VALUES(end_offset))), \
               first_timestamp = IF(state = ? OR VALUES(end_offset) <= VALUES(start_offset), first_timestamp, VALUES(first_timestamp)), \
               max_timestamp = IF(state = ? OR VALUES(end_offset) <= VALUES(start_offset), max_timestamp, VALUES(max_timestamp)), \
               immutable_at = IF(state = ?, IFNULL(immutable_at, NOW(3)), immutable_at), \
               state = IF(state = ?, VALUES(state), state)",
        )
        .bind(stream_id.0)
        .bind(extent_id.0 as i64)
        .bind(start_offset as i64)
        .bind(end_offset as i64)
        .bind(eff_min_ts)
        .bind(eff_max_ts)
        .bind(ExtentState::Immutable.as_u8())
        .bind(expected_epoch.0 as i32)
        .bind(ExtentState::Flushed.as_u8())
        .bind(ExtentState::Flushed.as_u8())
        .bind(ExtentState::Flushed.as_u8())
        .bind(ExtentState::Mutable.as_u8())
        .bind(ExtentState::Mutable.as_u8())
        .execute(&mut **tx)
        .await
        .context(DatabaseSnafu {
            message: context_msg,
        })?;
        Ok(())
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
        producer_state: &common::producer_state::ProducerStateUpdate,
        require_unready: bool,
        initial_activation: InitialActivation,
        schedule: Option<&crate::metadata::schedule::CommitGuard>,
        wal_fence: crate::metadata::types::WalFenceCommit,
    ) -> Result<(EpochSealResult, Option<AllocatedTransition>), StorageError> {
        if nodes.is_empty() {
            return InternalSnafu {
                message: "bump_epoch_and_seal_allocate: empty node list",
            }
            .fail();
        }

        let mut conn = self.pool.acquire().await.context(DatabaseSnafu {
            message: "acquire connection",
        })?;
        let mut tx = conn.begin().await.context(DatabaseSnafu {
            message: "begin transaction",
        })?;

        // Step 1: Lock the stream row and fence on the observed epoch.
        let stream_row = sqlx::query(
            "SELECT epoch, trim_offset, storage_class, cache_extents, producer_state, writer_token, wal_data_loss FROM stream WHERE stream_id = ? FOR UPDATE",
        )
        .bind(stream_id.0)
        .fetch_optional(&mut *tx)
        .await
        .context(DatabaseSnafu {
            message: "lock stream for epoch seal",
        })?;

        let stream_row = stream_row.ok_or_else(|| {
            InternalSnafu {
                message: format!("stream {} not found", stream_id),
            }
            .build()
        })?;

        let current_epoch = Epoch(stream_row.get::<i32, _>("epoch") as u32);
        let trim_offset = stream_row.get::<u64, _>("trim_offset");
        let mut current_writer_token = stream_row.get::<u64, _>("writer_token");
        let current_wal_data_loss = stream_row.get::<u8, _>("wal_data_loss") != 0;
        let mut effective_producer_state: Option<bytes::Bytes> = stream_row
            .get::<Option<Vec<u8>>, _>("producer_state")
            .filter(|v| !v.is_empty())
            .map(bytes::Bytes::from);
        if current_epoch != expected_epoch {
            // Another caller already bumped the epoch — return the current epoch's primary.
            let replica = sqlx::query(
                "SELECT node_addr FROM stream_replica \
                 WHERE stream_id = ? AND epoch = ? AND role = 0",
            )
            .bind(stream_id.0)
            .bind(current_epoch.0 as i32)
            .fetch_optional(&mut *tx)
            .await
            .context(DatabaseSnafu {
                message: "find current epoch primary",
            })?;

            let primary_addr = replica
                .map(|r| r.get::<String, _>("node_addr"))
                .unwrap_or_default();

            tx.commit()
                .await
                .context(DatabaseSnafu { message: "commit" })?;

            return Ok((
                EpochSealResult::EpochAlreadyAdvanced {
                    current_epoch,
                    primary_addr,
                },
                None,
            ));
        }

        if wal_fence.new_writer_token > 0 {
            if current_writer_token == 0 {
                return InternalSnafu {
                    message: format!("stream {stream_id} is not a managed WAL stream"),
                }
                .fail();
            }
            if current_wal_data_loss {
                return InternalSnafu {
                    message: format!("managed WAL stream {stream_id} has recorded data loss"),
                }
                .fail();
            }
            if wal_fence.new_writer_token <= current_writer_token {
                return common::errors::WriterFencedSnafu {
                    stream_id,
                    message: format!(
                        "stale writer token {} <= current {current_writer_token}",
                        wal_fence.new_writer_token
                    ),
                }
                .fail();
            }
        }

        if let Some(g) = schedule {
            if !g.matches(stream_id.0, expected_epoch.0, nodes) {
                return Err(crate::metadata::schedule::invalid("membership mismatch"));
            }
            super::schedule::validate_commit(&mut tx, g).await?;
        }

        if require_unready {
            // Activation gate: only a not-yet-Ready successor may be replaced.
            // A missing transition row is treated as already-ready (conservative:
            // never truncate an epoch some other writer may have activated).
            let activation: Option<u8> = sqlx::query(
                "SELECT activation_state FROM epoch_transition \
                 WHERE stream_id = ? AND epoch = ? AND kind = 0 FOR UPDATE",
            )
            .bind(stream_id.0)
            .bind(expected_epoch.0 as i32)
            .fetch_optional(&mut *tx)
            .await
            .context(DatabaseSnafu {
                message: "check epoch activation inside unready epoch seal tx",
            })?
            .and_then(|r| r.try_get::<u8, _>("activation_state").ok());

            if activation != Some(ActivationState::Pending.as_u8()) {
                tx.commit()
                    .await
                    .context(DatabaseSnafu { message: "commit" })?;
                return Ok((EpochSealResult::ExtentAlreadyReady, None));
            }
        }

        let new_epoch = Epoch(expected_epoch.0 + 1);

        // Step 2: Advance stream epoch within the same transaction.
        let bump_res = sqlx::query("UPDATE stream SET epoch = ? WHERE stream_id = ? AND epoch = ?")
            .bind(new_epoch.0 as i32)
            .bind(stream_id.0)
            .bind(expected_epoch.0 as i32)
            .execute(&mut *tx)
            .await
            .context(DatabaseSnafu {
                message: "bump stream epoch",
            })?;

        if bump_res.rows_affected() == 0 {
            return InternalSnafu {
                message: "epoch CAS failed inside transaction",
            }
            .fail();
        }

        let (effective_sealed_eid, effective_end_offset, max_reconciled_eid) =
            Self::seal_epoch_extents_tx(
                &mut tx,
                stream_id,
                expected_epoch,
                trim_offset,
                extent_id,
                end_offset,
                first_timestamp_ms,
                max_timestamp_ms,
                reconciled_extents,
            )
            .await?;

        if wal_fence.new_writer_token > 0 {
            sqlx::query(
                "UPDATE stream SET writer_token = ?, last_fenced_prev_epoch = ?, last_fenced_sealed_epoch = ?, last_fenced_committed_end = ? WHERE stream_id = ?",
            )
            .bind(wal_fence.new_writer_token)
            .bind(expected_epoch.0)
            .bind(new_epoch.0)
            .bind(effective_end_offset)
            .bind(stream_id.0)
            .execute(&mut *tx)
            .await
            .context(DatabaseSnafu {
                message: "advance managed WAL writer_token",
            })?;
            current_writer_token = wal_fence.new_writer_token;
        }
        if wal_fence.mark_data_loss && current_writer_token > 0 {
            sqlx::query("UPDATE stream SET wal_data_loss = 1 WHERE stream_id = ?")
                .bind(stream_id.0)
                .execute(&mut *tx)
                .await
                .context(DatabaseSnafu {
                    message: "mark managed WAL data loss",
                })?;
        }

        // IDP-002: Persist the truncated producer_state snapshot atomically with the epoch seal
        // (binding SQL NULL when a live seal truncated all batches away, and failing closed on
        // corrupt CRC). Only `Preserve` (metadata-only reopen / unready bump) skips the UPDATE.
        if let common::producer_state::ProducerStateUpdate::Replace(opt_blob) = producer_state {
            let truncated = match opt_blob.as_deref() {
                Some(blob) if !blob.is_empty() => {
                    common::producer_state::truncate_producer_state_blob(blob, effective_end_offset)
                        .map_err(|e| {
                            InternalSnafu {
                                message: format!(
                                    "corrupt producer_state during epoch bump for stream {stream_id}: {e}"
                                ),
                            }
                            .build()
                        })?
                }
                _ => None,
            };
            sqlx::query("UPDATE stream SET producer_state = ? WHERE stream_id = ?")
                .bind(truncated.as_deref())
                .bind(stream_id.0)
                .execute(&mut *tx)
                .await
                .context(DatabaseSnafu {
                    message: "update stream producer_state on epoch bump",
                })?;
            effective_producer_state = truncated.filter(|v| !v.is_empty());
        }

        // Step 4: Lock and increment stream_sequence atomically.
        sqlx::query("SELECT next_extent_id FROM stream_sequence WHERE stream_id = ? FOR UPDATE")
            .bind(stream_id.0)
            .fetch_one(&mut *tx)
            .await
            .context(DatabaseSnafu {
                message: "lock stream_sequence",
            })?;

        sqlx::query(
            "UPDATE stream_sequence SET next_extent_id = GREATEST(next_extent_id, ?) + 1 WHERE stream_id = ?",
        )
        .bind(max_reconciled_eid as i64)
        .bind(stream_id.0)
        .execute(&mut *tx)
        .await
        .context(DatabaseSnafu {
            message: "increment stream_sequence",
        })?;

        let seq_row = sqlx::query("SELECT next_extent_id FROM stream_sequence WHERE stream_id = ?")
            .bind(stream_id.0)
            .fetch_one(&mut *tx)
            .await
            .context(DatabaseSnafu {
                message: "read stream_sequence",
            })?;

        let new_extent_id = ExtentId(seq_row.get::<i64, _>("next_extent_id") as u32);
        let new_start_offset = effective_end_offset;

        // Step 5: Insert the new Active extent at new_epoch. Client discovery
        // (DescribeStream/DescribeExtent/Seek) hides it until its epoch
        // transition reaches activation Ready (see epoch_transition insert below).
        sqlx::query(
            "INSERT INTO extent (stream_id, extent_id, start_offset, end_offset, state, epoch) VALUES (?, ?, ?, ?, ?, ?)",
        )
        .bind(stream_id.0)
        .bind(new_extent_id.0 as i64)
        .bind(new_start_offset as i64)
        .bind(new_start_offset as i64)
        .bind(ExtentState::Mutable.as_u8())
        .bind(new_epoch.0 as i32)
        .execute(&mut *tx)
        .await
        .context(DatabaseSnafu {
            message: "insert successor extent",
        })?;

        let trim_offset = Self::advance_memory_trim_tx(&mut tx, stream_id, &stream_row).await?;

        // Step 6: Insert stream_replica rows for (stream_id, new_epoch), snapshotting
        // each node's current process incarnation_id for in-place restart detection.
        // Match both `Alive` and `Draining` so pre-picked candidates that concurrently
        // started draining during Phase 1 (R2-5) still snapshot their live incarnation.
        for (addr, role) in nodes {
            sqlx::query(
                "INSERT IGNORE INTO stream_replica (stream_id, epoch, node_addr, role, node_incarnation) \
                 VALUES (?, ?, ?, ?, COALESCE((SELECT incarnation_id FROM node WHERE addr = ? AND state IN (?, ?) LIMIT 1), 0))",
            )
            .bind(stream_id.0)
            .bind(new_epoch.0 as i32)
            .bind(addr)
            .bind(*role)
            .bind(addr)
            .bind(NodeState::Alive.as_u8())
            .bind(NodeState::Draining.as_u8())
            .execute(&mut *tx)
            .await
            .context(DatabaseSnafu {
                message: "insert successor stream_replica",
            })?;
        }

        // Step 7: Persist the epoch transition driving activation + Phase 2 for
        // this bump, atomically with the allocation above. When replacing an
        // unready epoch, supersede its transition first (same tx).
        if require_unready
            && let Some(old) = Self::lock_transition_tx(
                &mut tx,
                stream_id,
                expected_epoch,
                super::TransitionKind::Advance,
            )
            .await?
        {
            Self::apply_activation_cas_tx(
                &mut tx,
                &old,
                super::ActivationState::Superseded,
                Some(None),
                None,
                0,
                "replaced_unready",
                "bump_epoch_if_unready",
            )
            .await?;
        }
        // The sealed extent row can already be gone: the caller named an extent
        // id the prune step removed (or that was never inserted). Phase 2 then
        // redelivers a point range at the seal offset already committed above.
        let prev_start_offset: u64 =
            sqlx::query("SELECT start_offset FROM extent WHERE stream_id = ? AND extent_id = ?")
                .bind(stream_id.0)
                .bind(effective_sealed_eid.0 as i64)
                .fetch_optional(&mut *tx)
                .await
                .context(DatabaseSnafu {
                    message: "read sealed extent start for transition insert",
                })?
                .map(|row| row.get::<i64, _>("start_offset").max(0) as u64)
                .unwrap_or(effective_end_offset)
                .min(effective_end_offset);
        let transition_actor = match schedule {
            Some(g) => format!("schedule:{}", g.fence.intent.attempt_id),
            None => "bump_epoch_and_seal_allocate".to_owned(),
        };
        let inserted = Self::insert_transition_tx(
            &mut tx,
            stream_id,
            new_epoch,
            super::TransitionKind::Advance,
            Some((
                effective_sealed_eid,
                prev_start_offset,
                effective_end_offset,
            )),
            Some(new_extent_id),
            initial_activation.as_activation_state(),
            super::Phase2State::Pending,
            &transition_actor,
        )
        .await?;

        let allocated = if let Some(transition) = inserted {
            let ts_floor: u64 = sqlx::query(
                "SELECT MAX(max_timestamp) AS ts_floor FROM extent \
                 WHERE stream_id = ? AND state IN (?, ?)",
            )
            .bind(stream_id.0)
            .bind(ExtentState::Immutable.as_u8())
            .bind(ExtentState::Flushed.as_u8())
            .fetch_one(&mut *tx)
            .await
            .context(DatabaseSnafu {
                message: "read ts_floor inside epoch bump tx",
            })?
            .get::<Option<u64>, _>("ts_floor")
            .unwrap_or(0);
            Some(AllocatedTransition {
                transition,
                bootstrap: EpochBootstrap {
                    timestamp_floor_ms: ts_floor,
                    trim_offset,
                    producer_state: effective_producer_state,
                    writer_token: current_writer_token,
                },
            })
        } else {
            None
        };

        tx.commit()
            .await
            .context(DatabaseSnafu { message: "commit" })?;

        Ok((
            EpochSealResult::Sealed {
                new_epoch,
                new_extent_id,
                effective_sealed_extent_id: effective_sealed_eid,
                effective_end_offset,
            },
            allocated,
        ))
    }

    /// Return all `Sealed` (not yet `Flushed`) extents belonging to `(stream_id, epoch)`,
    /// ordered by `extent_id` ascending. Used for immediate DR flush when a Primary
    /// dies or restarts in-place and loses all in-memory extents of the sealed epoch.
    pub async fn get_immutable_extents_for_epoch(
        &self,
        stream_id: StreamId,
        epoch: Epoch,
    ) -> Result<Vec<ExtentRow>, StorageError> {
        let rows = sqlx::query(
            "SELECT extent_id, stream_id, start_offset, end_offset, first_timestamp, max_timestamp, state, epoch, s3_key \
             FROM extent WHERE stream_id = ? AND epoch = ? AND state = ? \
             ORDER BY extent_id ASC",
        )
        .bind(stream_id.0)
        .bind(epoch.0 as i32)
        .bind(ExtentState::Immutable.as_u8())
        .fetch_all(&self.pool)
        .await
        .context(DatabaseSnafu {
            message: "get_immutable_extents_for_epoch",
        })?;

        Ok(rows.into_iter().map(Self::map_extent_row).collect())
    }

    /// Return the latest sealed extent belonging to `(stream_id, epoch)`, if any.
    pub async fn get_latest_immutable_extent_for_epoch(
        &self,
        stream_id: StreamId,
        epoch: Epoch,
    ) -> Result<Option<ExtentRow>, StorageError> {
        let row = sqlx::query(
            "SELECT extent_id, stream_id, start_offset, end_offset, first_timestamp, max_timestamp, state, epoch, s3_key \
             FROM extent WHERE stream_id = ? AND epoch = ? AND state IN (?, ?) \
             ORDER BY extent_id DESC LIMIT 1",
        )
        .bind(stream_id.0)
        .bind(epoch.0 as i32)
        .bind(ExtentState::Immutable.as_u8())
        .bind(ExtentState::Flushed.as_u8())
        .fetch_optional(&self.pool)
        .await
        .context(DatabaseSnafu {
            message: "get_latest_immutable_extent_for_epoch",
        })?;

        Ok(row.map(Self::map_extent_row))
    }

    /// Get the active extent for a stream (there should be at most one).
    pub async fn get_mutable_extent(
        &self,
        stream_id: StreamId,
    ) -> Result<Option<ExtentRow>, StorageError> {
        let row = sqlx::query(
            "SELECT extent_id, stream_id, start_offset, end_offset, first_timestamp, max_timestamp, state, epoch, s3_key \
             FROM extent WHERE stream_id = ? AND state = ? ORDER BY extent_id DESC LIMIT 1",
        )
        .bind(stream_id.0)
        .bind(ExtentState::Mutable.as_u8())
        .fetch_optional(&self.pool)
        .await
        .context(DatabaseSnafu {
            message: "get_mutable_extent",
        })?;

        Ok(row.map(Self::map_extent_row))
    }

    /// Get the latest extent belonging to `(stream_id, epoch)` regardless of state.
    ///
    /// Used as a fallback during epoch seal when an autonomous `SealedOnly`
    /// backpressure seal transitioned the epoch's last extent to `Sealed`
    /// without allocating a within-epoch successor.
    pub async fn get_latest_extent_at_epoch(
        &self,
        stream_id: StreamId,
        epoch: Epoch,
    ) -> Result<Option<ExtentRow>, StorageError> {
        let row = sqlx::query(
            "SELECT extent_id, stream_id, start_offset, end_offset, first_timestamp, max_timestamp, state, epoch, s3_key \
             FROM extent WHERE stream_id = ? AND epoch = ? ORDER BY extent_id DESC LIMIT 1",
        )
        .bind(stream_id.0)
        .bind(epoch.0 as i32)
        .fetch_optional(&self.pool)
        .await
        .context(DatabaseSnafu {
            message: "get_latest_extent_at_epoch",
        })?;

        Ok(row.map(Self::map_extent_row))
    }

    /// Get all extents for a stream, ordered by extent_id.
    pub async fn get_extents(&self, stream_id: StreamId) -> Result<Vec<ExtentRow>, StorageError> {
        let rows = sqlx::query(
            "SELECT extent_id, stream_id, start_offset, end_offset, first_timestamp, max_timestamp, state, epoch, s3_key \
             FROM extent WHERE stream_id = ? ORDER BY extent_id",
        )
        .bind(stream_id.0)
        .fetch_all(&self.pool)
        .await
        .context(DatabaseSnafu {
            message: "get_extents",
        })?;

        Ok(rows.into_iter().map(Self::map_extent_row).collect())
    }

    /// Get all active extents that have a replica on the given node address.
    pub async fn get_mutable_extents_on_node(
        &self,
        node_addr: &str,
    ) -> Result<Vec<ExtentRow>, StorageError> {
        let rows = sqlx::query(
            "SELECT e.extent_id, e.stream_id, e.start_offset, e.end_offset, e.first_timestamp, e.max_timestamp, e.state, e.epoch, e.s3_key \
             FROM extent e \
             INNER JOIN stream_replica r ON e.stream_id = r.stream_id AND e.epoch = r.epoch \
             WHERE r.node_addr = ? AND e.state = ?",
        )
        .bind(node_addr)
        .bind(ExtentState::Mutable.as_u8())
        .fetch_all(&self.pool)
        .await
        .context(DatabaseSnafu {
            message: "get_mutable_extents_on_node",
        })?;

        Ok(rows.into_iter().map(Self::map_extent_row).collect())
    }

    /// Get all replicas for a (stream, epoch) pair, ordered by role.
    pub async fn get_replicas(
        &self,
        stream_id: StreamId,
        epoch: Epoch,
    ) -> Result<Vec<StreamReplicaRow>, StorageError> {
        let rows = sqlx::query(
            "SELECT stream_id, epoch, node_addr, role \
             FROM stream_replica \
             WHERE stream_id = ? AND epoch = ? ORDER BY role",
        )
        .bind(stream_id.0)
        .bind(epoch.0 as i32)
        .fetch_all(&self.pool)
        .await
        .context(DatabaseSnafu {
            message: "get_replicas",
        })?;

        Ok(rows
            .into_iter()
            .map(|r| StreamReplicaRow {
                stream_id: StreamId(r.get::<u32, _>("stream_id")),
                epoch: Epoch(r.get::<i32, _>("epoch") as u32),
                node_addr: r.get("node_addr"),
                role: r.get::<i8, _>("role") as u8,
            })
            .collect())
    }

    /// Map a sqlx Row to an ExtentRow.
    pub(super) fn map_extent_row(r: sqlx::mysql::MySqlRow) -> ExtentRow {
        let state_val = r.get::<i8, _>("state") as u8;
        let s3_key = r
            .try_get::<Option<String>, _>("s3_key")
            .ok()
            .flatten()
            .filter(|k| !k.is_empty());
        let first_timestamp_ms = r.try_get::<u64, _>("first_timestamp").unwrap_or(0);
        let max_timestamp_ms = r.try_get::<u64, _>("max_timestamp").unwrap_or(0);
        ExtentRow {
            extent_id: ExtentId(r.get::<i64, _>("extent_id") as u32),
            stream_id: StreamId(r.get::<u32, _>("stream_id")),
            start_offset: r.get::<i64, _>("start_offset") as u64,
            end_offset: r.get::<i64, _>("end_offset") as u64,
            first_timestamp_ms,
            max_timestamp_ms,
            state: ExtentState::from_u8(state_val).unwrap_or(ExtentState::Unspecified),
            epoch: Epoch(r.get::<i32, _>("epoch") as u32),
            s3_key,
        }
    }

    // ── Management API queries ──
}
