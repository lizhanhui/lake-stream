use super::DatabaseSnafu;
use common::errors::StorageError;
use common::types::{
    Epoch, ExtentId, ExtentProgressEntry, ExtentState, NodeState, StorageClass, StreamId,
};
use snafu::ResultExt;
use sqlx::{Acquire, Row};

use super::{ClusterInventorySnapshot, MetadataGcStats, MySqlMetadataBackend};
use crate::metadata::ExtentBounds;

impl MySqlMetadataBackend {
    /// Record a progress update for an active extent (periodic observability report).
    ///
    /// Updates end_offset for the extent if the reported offset is larger than
    /// the current value. Only updates Active extents. Idempotent and epoch-validated.
    /// Update periodic write progress for an active extent (observability).
    ///
    /// Executed as a single lock-free monotonic `UPDATE` filtered by `(stream_id,
    /// extent_id, epoch, state = Active)` — avoiding `SELECT ... FROM stream FOR UPDATE`
    /// lock contention every 5s across active streams (#11).
    pub async fn record_extent_progress(
        &self,
        stream_id: StreamId,
        epoch: Epoch,
        extent_id: ExtentId,
        current_offset: u64,
    ) -> Result<(), StorageError> {
        sqlx::query(
            "UPDATE extent SET end_offset = ? \
             WHERE stream_id = ? AND extent_id = ? AND epoch = ? AND state = ? AND end_offset < ?",
        )
        .bind(current_offset as i64)
        .bind(stream_id.0)
        .bind(extent_id.0 as i64)
        .bind(epoch.0 as i32)
        .bind(ExtentState::Mutable.as_u8())
        .bind(current_offset as i64)
        .execute(&self.pool)
        .await
        .context(DatabaseSnafu {
            message: "update extent progress",
        })?;
        Ok(())
    }

    /// Apply a batch of active extent progress updates in chunked primary-key
    /// `CASE` `UPDATE` statements (`CARBON-006`), amortizing `N` MySQL round-trips
    /// down to `ceil(N / 256)` without locking `stream` rows.
    pub async fn record_extent_progress_batch(
        &self,
        entries: &[ExtentProgressEntry],
    ) -> Result<(), StorageError> {
        const BATCH_CHUNK_SIZE: usize = 256;
        if entries.is_empty() {
            return Ok(());
        }
        let active_state = ExtentState::Mutable.as_u8();
        for chunk in entries.chunks(BATCH_CHUNK_SIZE) {
            if chunk.len() == 1 {
                let e = &chunk[0];
                self.record_extent_progress(e.stream_id, e.epoch, e.extent_id, e.current_offset.0)
                    .await?;
                continue;
            }
            let mut qb =
                sqlx::QueryBuilder::<sqlx::MySql>::new("UPDATE extent SET end_offset = CASE ");
            for e in chunk {
                let off = e.current_offset.0 as i64;
                qb.push("WHEN stream_id = ")
                    .push_bind(e.stream_id.0)
                    .push(" AND extent_id = ")
                    .push_bind(e.extent_id.0 as i64)
                    .push(" AND epoch = ")
                    .push_bind(e.epoch.0 as i32)
                    .push(" AND state = ")
                    .push_bind(active_state)
                    .push(" AND end_offset < ")
                    .push_bind(off)
                    .push(" THEN ")
                    .push_bind(off)
                    .push(" ");
            }
            qb.push("ELSE end_offset END WHERE state = ")
                .push_bind(active_state)
                .push(" AND (stream_id, extent_id) IN (");
            for (idx, e) in chunk.iter().enumerate() {
                if idx > 0 {
                    qb.push(", ");
                }
                qb.push("(")
                    .push_bind(e.stream_id.0)
                    .push(", ")
                    .push_bind(e.extent_id.0 as i64)
                    .push(")");
            }
            qb.push(")");
            qb.build()
                .persistent(false)
                .execute(&self.pool)
                .await
                .context(DatabaseSnafu {
                    message: "record_extent_progress_batch",
                })?;
        }
        Ok(())
    }

    /// Record that an extent was flushed to S3 (EN confirms upload via UpdateExtentFlushed).
    ///
    /// Terminal state is always `Flushed` and this is an upsert: the extent row may
    /// not yet exist when this notification arrives, because the preceding
    /// `UpdateExtentSealed` is an independent fire-and-forget frame that may be
    /// reordered, dropped on a full channel, or lost across an SM reconnect/failover.
    /// The handler therefore accepts any starting row state:
    ///
    /// - **row missing**  → `INSERT` a fresh row directly in state `Flushed` with the
    ///   offsets from the notification. A later `record_extent_sealed` for the same
    ///   extent is a no-op (its `INSERT IGNORE` finds the row; its
    ///   `UPDATE ... WHERE state = Active` matches zero rows).
    /// - **`Active`**    → `UPDATE` to `Flushed`, set `end_offset` (may have been a
    ///   stale placeholder) and backfill `immutable_at`.
    /// - **`Sealed`**    → `UPDATE` to `Flushed` (the normal, in-order path).
    /// - **`Flushed`**   → idempotent no-op.
    ///
    /// Epoch semantics: the reported epoch is the **per-extent creation epoch**
    /// (immutable after allocation), NOT the stream's current epoch — which may be
    /// higher after an SM-driven seal/failover bumped it. We validate the reported
    /// epoch against the *extent row's* stored epoch only (after the seeding
    /// INSERT IGNORE + re-read). A mismatch is a stale/bogus notification and is
    /// skipped.
    /// Record that an extent was flushed to S3, storing `s3_key` (or a default
    /// canonical key when `None`) and `flushed_at` alongside the state transition.
    ///
    /// Returns `Ok(true)` **only** when the extent is authoritatively in
    /// `ExtentState::Flushed` for `epoch` at `end_offset >= db_end_offset`.
    /// Returns `Ok(false)` when a truncated or wrong-epoch flush was rejected so
    /// the caller does NOT broadcast `ForwardFlushed` and evict unflushed RAM (#5).
    pub async fn record_extent_flushed(
        &self,
        stream_id: StreamId,
        epoch: Epoch,
        extent_id: ExtentId,
        bounds: ExtentBounds,
        s3_key: Option<&str>,
    ) -> Result<bool, StorageError> {
        let ExtentBounds {
            start_offset,
            end_offset,
            first_timestamp_ms,
            max_timestamp_ms,
        } = bounds;
        let owned_default;
        let s3_key = match s3_key.filter(|k| !k.is_empty()) {
            Some(k) => k,
            None => {
                owned_default = format!("data/{}/{}_{}.dat", stream_id.0, start_offset, end_offset);
                &owned_default
            }
        };
        let mut conn = self.pool.acquire().await.context(DatabaseSnafu {
            message: "acquire connection",
        })?;
        let mut tx = conn.begin().await.context(DatabaseSnafu {
            message: "begin transaction",
        })?;

        // Lock stream row to serialize against concurrent epoch seals.
        let stream_row = sqlx::query("SELECT epoch FROM stream WHERE stream_id = ? FOR UPDATE")
            .bind(stream_id.0)
            .fetch_optional(&mut *tx)
            .await
            .context(DatabaseSnafu {
                message: "lock stream",
            })?;

        if stream_row.is_none() {
            return common::errors::UnknownStreamSnafu { stream_id }.fail();
        }

        // Causal invariant (Pillar 3): an extent MUST already exist in state
        // `Sealed` (or `Flushed` on idempotent retry) before `UpdateExtentFlushed`
        // can arrive. Missing rows and `Active` rows are rejected cleanly.
        let existing_row = sqlx::query(
            "SELECT epoch, state, start_offset, end_offset FROM extent \
             WHERE stream_id = ? AND extent_id = ? FOR UPDATE",
        )
        .bind(stream_id.0)
        .bind(extent_id.0 as i64)
        .fetch_optional(&mut *tx)
        .await
        .context(DatabaseSnafu {
            message: "lock extent",
        })?;

        let Some(row) = existing_row else {
            log::warn!(
                "record_extent_flushed: missing extent {} for stream {} (epoch={}) — rejecting",
                extent_id,
                stream_id,
                epoch.0,
            );
            tx.commit()
                .await
                .context(DatabaseSnafu { message: "commit" })?;
            return Ok(false);
        };

        let extent_epoch = Epoch(row.get::<i32, _>("epoch") as u32);
        let state_raw = row.get::<i8, _>("state") as u8;
        let db_start_offset = row.get::<i64, _>("start_offset").max(0) as u64;
        let db_end_offset = row.get::<i64, _>("end_offset").max(0) as u64;
        let extent_state = ExtentState::from_u8(state_raw).unwrap_or(ExtentState::Unspecified);

        if epoch != extent_epoch || start_offset != db_start_offset || end_offset != db_end_offset {
            log::warn!(
                "record_extent_flushed: mismatch for stream {} extent {}: \
                 reported (epoch={}, [{}, {})) != DB (epoch={}, [{}, {}), state={:?}) — rejecting",
                stream_id,
                extent_id,
                epoch.0,
                start_offset,
                end_offset,
                extent_epoch.0,
                db_start_offset,
                db_end_offset,
                extent_state,
            );
            tx.commit()
                .await
                .context(DatabaseSnafu { message: "commit" })?;
            return Ok(false);
        }

        let is_non_empty = end_offset > start_offset;
        let committed_flushed = match extent_state {
            ExtentState::Immutable => {
                sqlx::query(
                    "UPDATE extent SET state = ?, s3_key = ?, flushed_at = NOW(3), \
                        first_timestamp = IF(?, ?, first_timestamp), \
                        max_timestamp = IF(?, ?, max_timestamp) \
                     WHERE stream_id = ? AND extent_id = ? AND state = ?",
                )
                .bind(ExtentState::Flushed.as_u8())
                .bind(s3_key)
                .bind(is_non_empty)
                .bind(first_timestamp_ms)
                .bind(is_non_empty)
                .bind(max_timestamp_ms)
                .bind(stream_id.0)
                .bind(extent_id.0 as i64)
                .bind(ExtentState::Immutable.as_u8())
                .execute(&mut *tx)
                .await
                .context(DatabaseSnafu {
                    message: "update extent flushed (from Sealed)",
                })?;
                log::info!(
                    "record_extent_flushed: stream {} extent {} Sealed→Flushed (epoch={}, s3_key={})",
                    stream_id,
                    extent_id,
                    epoch.0,
                    s3_key,
                );
                true
            }
            ExtentState::Flushed => {
                sqlx::query(
                    "UPDATE extent SET s3_key = IFNULL(s3_key, ?), flushed_at = IFNULL(flushed_at, NOW(3)), \
                        first_timestamp = IF(?, ?, first_timestamp), \
                        max_timestamp = IF(?, ?, max_timestamp) \
                     WHERE stream_id = ? AND extent_id = ? AND state = ?",
                )
                .bind(s3_key)
                .bind(is_non_empty)
                .bind(first_timestamp_ms)
                .bind(is_non_empty)
                .bind(max_timestamp_ms)
                .bind(stream_id.0)
                .bind(extent_id.0 as i64)
                .bind(ExtentState::Flushed.as_u8())
                .execute(&mut *tx)
                .await
                .context(DatabaseSnafu {
                    message: "backfill flushed extent metadata",
                })?;
                log::debug!(
                    "record_extent_flushed: stream {} extent {} already Flushed (epoch={}), idempotent",
                    stream_id,
                    extent_id,
                    epoch.0,
                );
                true
            }
            ExtentState::Mutable | ExtentState::Unspecified => {
                log::warn!(
                    "record_extent_flushed: stream {} extent {} is in state {:?} (expected Sealed/Flushed, epoch={}) — rejecting",
                    stream_id,
                    extent_id,
                    extent_state,
                    epoch.0,
                );
                false
            }
        };

        tx.commit()
            .await
            .context(DatabaseSnafu { message: "commit" })?;

        Ok(committed_flushed)
    }

    /// Reconcile extents reported by a surviving EN during crash recovery.
    ///
    /// For each extent in the report, insert it if missing and update stream_sequence.
    /// Extents that are reported as sealed get their end_offset set.
    pub async fn reconcile_extents(
        &self,
        stream_id: StreamId,
        epoch: Epoch,
        extents: &[(ExtentId, u64, u64, ExtentState)], // (extent_id, start_offset, end_offset, state)
    ) -> Result<(), StorageError> {
        let mut conn = self.pool.acquire().await.context(DatabaseSnafu {
            message: "acquire connection",
        })?;
        let mut tx = conn.begin().await.context(DatabaseSnafu {
            message: "begin transaction",
        })?;

        // Fence against concurrent epoch bumps (`CARBON-001`): never insert
        // reported extents for a superseded epoch after `stream.epoch` advanced.
        let stream_row = sqlx::query("SELECT epoch, trim_offset, storage_class, cache_extents FROM stream WHERE stream_id = ? FOR UPDATE")
            .bind(stream_id.0)
            .fetch_optional(&mut *tx)
            .await
            .context(DatabaseSnafu {
                message: "lock stream for reconcile_extents",
            })?;
        let Some(stream_row) = stream_row else {
            tx.commit()
                .await
                .context(DatabaseSnafu { message: "commit" })?;
            return Ok(());
        };
        let current_epoch = Epoch(stream_row.get::<i32, _>("epoch") as u32);
        if current_epoch != epoch {
            tx.commit()
                .await
                .context(DatabaseSnafu { message: "commit" })?;
            return Ok(());
        }

        let mut max_extent_id: u32 = 0;

        for (extent_id, start_offset, end_offset, state) in extents {
            if extent_id.0 > max_extent_id {
                max_extent_id = extent_id.0;
            }

            let db_state = if *state == ExtentState::Mutable {
                ExtentState::Mutable
            } else {
                ExtentState::Immutable
            };

            // Insert if not exists (populating immutable_at when already Sealed);
            // on duplicate key, evaluate end_offset and immutable_at BEFORE updating
            // `state` because MySQL evaluates ON DUPLICATE KEY UPDATE assignments
            // left-to-right and later expressions observe the updated column value.
            sqlx::query(
                "INSERT INTO extent (stream_id, extent_id, start_offset, end_offset, state, epoch, immutable_at) \
                 VALUES (?, ?, ?, ?, ?, ?, IF(? = 2, NOW(3), NULL)) \
                 ON DUPLICATE KEY UPDATE \
                   start_offset = IF(start_offset = 0 AND VALUES(start_offset) > 0, VALUES(start_offset), start_offset), \
                   end_offset = IF(state = 1 AND VALUES(state) = 2, VALUES(end_offset), end_offset), \
                   immutable_at = IF( \
                       (state = 1 AND VALUES(state) = 2) OR (VALUES(state) = 2 AND immutable_at IS NULL), \
                       NOW(3), \
                       immutable_at \
                   ), \
                   state = IF(state = 1 AND VALUES(state) = 2, VALUES(state), state)",
            )
            .bind(stream_id.0)
            .bind(extent_id.0 as i64)
            .bind(*start_offset as i64)
            .bind(*end_offset as i64)
            .bind(db_state.as_u8())
            .bind(epoch.0 as i32)
            .bind(db_state.as_u8())
            .execute(&mut *tx)
            .await
            .context(DatabaseSnafu { message: "reconcile extent" })?;
        }

        // Update stream_sequence to be at least max_extent_id + 1.
        if max_extent_id > 0 {
            sqlx::query(
                "UPDATE stream_sequence SET next_extent_id = GREATEST(next_extent_id, ?) WHERE stream_id = ?",
            )
            .bind((max_extent_id + 1) as i64)
            .bind(stream_id.0)
            .execute(&mut *tx)
            .await
            .context(DatabaseSnafu { message: "update stream_sequence" })?;
        }

        Self::advance_memory_trim_tx(&mut tx, stream_id, &stream_row).await?;
        tx.commit()
            .await
            .context(DatabaseSnafu { message: "commit" })?;

        Ok(())
    }

    // ── Metadata retention GC & observability (`CARBON-015`) ──

    /// Prune expired historical metadata rows (`extent` and orphaned `stream_replica`)
    /// older than `retention_secs`, enforcing a **strict contiguous prefix trim** per
    /// stream (`CARBON-015`):
    ///
    /// - Eligible rows:
    ///   - Any `Flushed` extent with `flushed_at < NOW(3) - INTERVAL retention_secs SECOND`
    ///   - For `StorageClass::Memory` streams, also any `Sealed` extent with
    ///     `immutable_at < NOW(3) - INTERVAL retention_secs SECOND`
    /// - Never deletes a stream's latest (`MAX(extent_id)`) extent, even under `SealedOnly`
    ///   backpressure, so every stream keeps an anchor extent.
    /// - Stops at the first non-eligible extent in `extent_id ASC` order so retention GC
    ///   never creates offset holes if a newer extent flushed ahead of an older one.
    /// - Advances `stream.trim_offset` atomically and deletes orphaned `stream_replica` rows
    ///   whose `epoch < stream.epoch` and no remaining extent references.
    pub async fn prune_expired_metadata(
        &self,
        retention_secs: u64,
        batch_size: u32,
    ) -> Result<MetadataGcStats, StorageError> {
        if retention_secs == 0 || batch_size == 0 {
            return Ok(MetadataGcStats::default());
        }

        let retention_i64 = retention_secs.min(i64::MAX as u64) as i64;
        let candidate_rows = sqlx::query(
            "SELECT DISTINCT e.stream_id \
             FROM extent e \
             INNER JOIN stream s ON e.stream_id = s.stream_id \
             WHERE (e.state = ? AND e.flushed_at IS NOT NULL AND e.flushed_at < NOW(3) - INTERVAL ? SECOND) \
                OR (s.storage_class = ? AND e.state = ? AND e.immutable_at IS NOT NULL AND e.immutable_at < NOW(3) - INTERVAL ? SECOND) \
             LIMIT 64",
        )
        .bind(ExtentState::Flushed.as_u8())
        .bind(retention_i64)
        .bind(StorageClass::Memory.as_u8())
        .bind(ExtentState::Immutable.as_u8())
        .bind(retention_i64)
        .fetch_all(&self.pool)
        .await
        .context(DatabaseSnafu {
            message: "prune_expired_metadata (find candidate streams)",
        })?;

        if candidate_rows.is_empty() {
            return Ok(MetadataGcStats::default());
        }

        let mut stats = MetadataGcStats::default();
        let mut remaining_budget = batch_size as u64;

        for row in candidate_rows {
            if remaining_budget == 0 {
                break;
            }
            let stream_id = StreamId(row.get::<u32, _>("stream_id"));

            let mut conn = self.pool.acquire().await.context(DatabaseSnafu {
                message: "prune_expired_metadata (acquire)",
            })?;
            let mut tx = conn.begin().await.context(DatabaseSnafu {
                message: "prune_expired_metadata (begin tx)",
            })?;

            let stream_row = sqlx::query(
                "SELECT epoch, trim_offset, storage_class FROM stream WHERE stream_id = ? FOR UPDATE",
            )
            .bind(stream_id.0)
            .fetch_optional(&mut *tx)
            .await
            .context(DatabaseSnafu {
                message: "prune_expired_metadata (lock stream)",
            })?;
            let Some(stream_row) = stream_row else {
                tx.commit().await.context(DatabaseSnafu {
                    message: "prune_expired_metadata (commit empty)",
                })?;
                continue;
            };

            let current_epoch = stream_row.get::<i32, _>("epoch");
            let current_trim = stream_row.get::<u64, _>("trim_offset");
            let storage_class = StorageClass::from_u8(stream_row.get::<u8, _>("storage_class"))
                .unwrap_or(StorageClass::S3);

            let max_eid: u32 = sqlx::query(
                "SELECT COALESCE(MAX(extent_id), 0) AS max_eid FROM extent WHERE stream_id = ?",
            )
            .bind(stream_id.0)
            .fetch_one(&mut *tx)
            .await
            .context(DatabaseSnafu {
                message: "prune_expired_metadata (max extent_id)",
            })?
            .try_get::<i64, _>("max_eid")
            .unwrap_or(0)
            .max(0) as u32;

            if max_eid == 0 {
                tx.commit().await.context(DatabaseSnafu {
                    message: "prune_expired_metadata (commit no extents)",
                })?;
                continue;
            }

            let prefix_rows = sqlx::query(
                "SELECT extent_id, end_offset, state, \
                        IF(flushed_at IS NOT NULL AND flushed_at < NOW(3) - INTERVAL ? SECOND, 1, 0) AS flushed_expired, \
                        IF(immutable_at IS NOT NULL AND immutable_at < NOW(3) - INTERVAL ? SECOND, 1, 0) AS sealed_expired \
                 FROM extent \
                 WHERE stream_id = ? \
                 ORDER BY extent_id ASC \
                 LIMIT ?",
            )
            .bind(retention_i64)
            .bind(retention_i64)
            .bind(stream_id.0)
            .bind(remaining_budget as i64)
            .fetch_all(&mut *tx)
            .await
            .context(DatabaseSnafu {
                message: "prune_expired_metadata (scan prefix)",
            })?;

            let mut max_pruned_eid: Option<u32> = None;
            let mut new_trim_offset = current_trim;
            let mut pruned_for_stream = 0u64;

            for ext_row in prefix_rows {
                let eid = ext_row.get::<i32, _>("extent_id") as u32;
                if eid >= max_eid {
                    // Always retain at least the stream's latest extent as an anchor.
                    break;
                }
                let state = ExtentState::from_u8(ext_row.get::<i8, _>("state") as u8)
                    .unwrap_or(ExtentState::Mutable);
                let flushed_expired = ext_row.get::<i64, _>("flushed_expired") != 0;
                let sealed_expired = ext_row.get::<i64, _>("sealed_expired") != 0;

                let eligible = (state == ExtentState::Flushed && flushed_expired)
                    || (storage_class == StorageClass::Memory
                        && state == ExtentState::Immutable
                        && sealed_expired);
                if !eligible {
                    // Strict contiguous prefix: stop at the first non-expired or unflushed extent.
                    break;
                }

                let end_offset = ext_row.get::<i64, _>("end_offset").max(0) as u64;
                max_pruned_eid = Some(eid);
                new_trim_offset = new_trim_offset.max(end_offset);
                pruned_for_stream += 1;
            }

            if let Some(cutoff_eid) = max_pruned_eid {
                let del_ext =
                    sqlx::query("DELETE FROM extent WHERE stream_id = ? AND extent_id <= ?")
                        .bind(stream_id.0)
                        .bind(cutoff_eid as i64)
                        .execute(&mut *tx)
                        .await
                        .context(DatabaseSnafu {
                            message: "prune_expired_metadata (delete extents)",
                        })?;

                sqlx::query(
                    "UPDATE stream SET trim_offset = GREATEST(trim_offset, ?) WHERE stream_id = ?",
                )
                .bind(new_trim_offset)
                .bind(stream_id.0)
                .execute(&mut *tx)
                .await
                .context(DatabaseSnafu {
                    message: "prune_expired_metadata (advance trim_offset)",
                })?;

                let del_rep = sqlx::query(
                    "DELETE r FROM stream_replica r \
                     WHERE r.stream_id = ? AND r.epoch < ? \
                       AND NOT EXISTS ( \
                           SELECT 1 FROM extent e \
                           WHERE e.stream_id = r.stream_id AND e.epoch = r.epoch \
                       )",
                )
                .bind(stream_id.0)
                .bind(current_epoch)
                .execute(&mut *tx)
                .await
                .context(DatabaseSnafu {
                    message: "prune_expired_metadata (delete orphaned replicas)",
                })?;

                // Prune terminal epoch_transition rows (and their events) whose
                // extents have all aged out past retention, preserving the
                // current epoch and any non-terminal transition.
                let act_na = super::ActivationState::NotApplicable.as_u8();
                let act_ready = super::ActivationState::Ready.as_u8();
                let act_superseded = super::ActivationState::Superseded.as_u8();
                let p2_na = super::Phase2State::NotApplicable.as_u8();
                let p2_committed = super::Phase2State::Committed.as_u8();
                sqlx::query(
                    "DELETE ev FROM epoch_transition_event ev \
                     INNER JOIN epoch_transition t \
                       ON ev.stream_id = t.stream_id AND ev.epoch = t.epoch AND ev.kind = t.kind \
                     WHERE t.stream_id = ? AND t.epoch < ? \
                       AND t.activation_state IN (?, ?, ?) AND t.phase2_state IN (?, ?) \
                       AND NOT EXISTS ( \
                           SELECT 1 FROM extent e \
                           WHERE e.stream_id = t.stream_id AND e.epoch = t.epoch \
                       )",
                )
                .bind(stream_id.0)
                .bind(current_epoch)
                .bind(act_na)
                .bind(act_ready)
                .bind(act_superseded)
                .bind(p2_na)
                .bind(p2_committed)
                .execute(&mut *tx)
                .await
                .context(DatabaseSnafu {
                    message: "prune_expired_metadata (delete orphaned transition events)",
                })?;

                sqlx::query(
                    "DELETE t FROM epoch_transition t \
                     WHERE t.stream_id = ? AND t.epoch < ? \
                       AND t.activation_state IN (?, ?, ?) AND t.phase2_state IN (?, ?) \
                       AND NOT EXISTS ( \
                           SELECT 1 FROM extent e \
                           WHERE e.stream_id = t.stream_id AND e.epoch = t.epoch \
                       )",
                )
                .bind(stream_id.0)
                .bind(current_epoch)
                .bind(act_na)
                .bind(act_ready)
                .bind(act_superseded)
                .bind(p2_na)
                .bind(p2_committed)
                .execute(&mut *tx)
                .await
                .context(DatabaseSnafu {
                    message: "prune_expired_metadata (delete orphaned transitions)",
                })?;

                let actual_pruned = del_ext.rows_affected();
                stats.extents_pruned += actual_pruned;
                stats.replicas_pruned += del_rep.rows_affected();
                stats.streams_trimmed += 1;
                remaining_budget = remaining_budget.saturating_sub(pruned_for_stream);
            }

            tx.commit().await.context(DatabaseSnafu {
                message: "prune_expired_metadata (commit)",
            })?;
        }

        Ok(stats)
    }

    /// Fetch lightweight cluster inventory counts for Prometheus/OTLP metrics (`CARBON-015`).
    pub async fn get_inventory_metrics(&self) -> Result<ClusterInventorySnapshot, StorageError> {
        let mut snap = ClusterInventorySnapshot::default();

        let node_rows = sqlx::query("SELECT state, COUNT(*) AS cnt FROM node GROUP BY state")
            .fetch_all(&self.pool)
            .await
            .context(DatabaseSnafu {
                message: "get_inventory_metrics (nodes)",
            })?;
        for r in node_rows {
            let state = r.get::<i8, _>("state") as u8;
            let cnt = r.get::<i64, _>("cnt").max(0) as u64;
            if state == NodeState::Alive.as_u8() {
                snap.nodes_alive += cnt;
            } else if state == NodeState::Draining.as_u8() {
                snap.nodes_draining += cnt;
            } else {
                snap.nodes_dead += cnt;
            }
        }

        let stream_row = sqlx::query("SELECT COUNT(*) AS cnt FROM stream")
            .fetch_one(&self.pool)
            .await
            .context(DatabaseSnafu {
                message: "get_inventory_metrics (streams)",
            })?;
        snap.streams_total = stream_row.get::<i64, _>("cnt").max(0) as u64;

        let extent_rows = sqlx::query("SELECT state, COUNT(*) AS cnt FROM extent GROUP BY state")
            .fetch_all(&self.pool)
            .await
            .context(DatabaseSnafu {
                message: "get_inventory_metrics (extents)",
            })?;
        for r in extent_rows {
            let state = ExtentState::from_u8(r.get::<i8, _>("state") as u8);
            let cnt = r.get::<i64, _>("cnt").max(0) as u64;
            match state {
                Some(ExtentState::Mutable) => snap.extents_mutable += cnt,
                Some(ExtentState::Immutable) => snap.extents_immutable += cnt,
                Some(ExtentState::Flushed) => snap.extents_flushed += cnt,
                Some(ExtentState::Unspecified) | None => {}
            }
        }

        Ok(snap)
    }
}
