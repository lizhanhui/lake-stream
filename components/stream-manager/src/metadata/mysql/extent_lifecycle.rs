use common::errors::{DatabaseSnafu, InternalSnafu, StorageError};
use common::types::{Epoch, ExtentId, ExtentState, StreamId};
use snafu::ResultExt;
use sqlx::{Acquire, Row};

use super::MySqlMetadataBackend;

impl MySqlMetadataBackend {
    /// The active extent occupies one cache slot. Count actual rows (IDs may
    /// skip on epoch changes) while the caller holds the stream's epoch lock.
    /// A late seal cannot move the retained prefix backwards. Keep history for
    /// recovery and let metadata GC reclaim it independently.
    pub(super) async fn advance_memory_trim_tx(
        tx: &mut sqlx::Transaction<'_, sqlx::MySql>,
        stream_id: StreamId,
        row: &sqlx::mysql::MySqlRow,
    ) -> Result<u64, StorageError> {
        let trim = row.get::<u64, _>("trim_offset");
        let cache = row.get::<u16, _>("cache_extents");
        if row.get::<u8, _>("storage_class") != common::types::StorageClass::Memory.as_u8()
            || cache == 0
        {
            return Ok(trim);
        }
        let start = sqlx::query_scalar::<_, i64>(
            "SELECT start_offset FROM extent WHERE stream_id = ? ORDER BY extent_id DESC LIMIT 1 OFFSET ?",
        )
        .bind(stream_id.0)
        .bind(u32::from(cache - 1))
        .fetch_optional(&mut **tx)
        .await.context(DatabaseSnafu { message: "find oldest retained Memory extent" })?
        .unwrap_or(0).max(0) as u64;
        if start > trim {
            sqlx::query("UPDATE stream SET trim_offset = ? WHERE stream_id = ?")
                .bind(start)
                .bind(stream_id.0)
                .execute(&mut **tx)
                .await
                .context(DatabaseSnafu {
                    message: "advance Memory trim offset",
                })?;
        }
        Ok(trim.max(start))
    }

    /// Record an extent sealed notification from a Primary EN (autonomous extent creation).
    ///
    /// Handles out-of-order notifications gracefully:
    /// 1. Insert the sealed extent if it doesn't exist yet (out-of-order case).
    /// 2. Seal it (idempotent — only updates Active extents).
    /// 3. Insert the new active extent (idempotent — INSERT IGNORE).
    /// 4. Fix start_offset of the new extent if it was inserted out-of-order
    ///    with a placeholder (start_offset=0 from a later notification).
    /// 5. Update stream_sequence.
    ///
    /// No replica manipulation needed — replicas are stored at (stream_id, epoch)
    /// level and all extents within an epoch inherit the same replica set.
    ///
    /// Safe against a racing `record_extent_flushed`: if the flushed notification
    /// arrived first and installed a row in state `Flushed`, the `INSERT IGNORE`
    /// Record an autonomous quorum-sealed extent and (optionally) its successor
    /// (`new_extent_id > 0`).
    ///
    /// Returns `Ok(true)` if `epoch` matches the stream's current active epoch,
    /// or `Ok(false)` if the stream has already moved to a newer epoch (stale).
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
        let mut conn = self.pool.acquire().await.context(DatabaseSnafu {
            message: "acquire connection",
        })?;
        let mut tx = conn.begin().await.context(DatabaseSnafu {
            message: "begin transaction",
        })?;

        // Validate epoch matches current stream epoch.
        let row = sqlx::query("SELECT epoch, trim_offset, storage_class, cache_extents FROM stream WHERE stream_id = ? FOR UPDATE")
            .bind(stream_id.0)
            .fetch_optional(&mut *tx)
            .await
            .context(DatabaseSnafu {
                message: "lock stream",
            })?;

        let Some(row) = row else {
            return common::errors::UnknownStreamSnafu { stream_id }.fail();
        };
        if epoch != Epoch(row.get::<i32, _>("epoch") as u32) {
            tx.commit()
                .await
                .context(DatabaseSnafu { message: "commit" })?;
            return Ok(false);
        }

        let (eff_min_ts, eff_max_ts) = if end_offset > start_offset {
            (first_timestamp_ms, max_timestamp_ms)
        } else {
            (0, 0)
        };

        // Upsert the sealed extent with its explicit authoritative [start_offset, end_offset)
        // and [first_timestamp, max_timestamp]. Idempotent: never regresses Flushed -> Sealed.
        sqlx::query(
            "INSERT INTO extent (stream_id, extent_id, start_offset, end_offset, first_timestamp, max_timestamp, state, epoch, immutable_at) \
             VALUES (?, ?, ?, ?, ?, ?, ?, ?, NOW(3)) \
             ON DUPLICATE KEY UPDATE \
               start_offset = VALUES(start_offset), \
               end_offset = IF(state = ?, end_offset, VALUES(end_offset)), \
               first_timestamp = IF(state = ? OR VALUES(end_offset) <= VALUES(start_offset), first_timestamp, VALUES(first_timestamp)), \
               max_timestamp = IF(state = ? OR VALUES(end_offset) <= VALUES(start_offset), max_timestamp, VALUES(max_timestamp)), \
               immutable_at = IFNULL(immutable_at, NOW(3)), \
               state = IF(state = ?, VALUES(state), state)",
        )
        .bind(stream_id.0)
        .bind(sealed_extent_id.0 as i64)
        .bind(start_offset as i64)
        .bind(end_offset as i64)
        .bind(eff_min_ts)
        .bind(eff_max_ts)
        .bind(ExtentState::Immutable.as_u8())
        .bind(epoch.0 as i32)
        .bind(ExtentState::Flushed.as_u8())
        .bind(ExtentState::Flushed.as_u8())
        .bind(ExtentState::Flushed.as_u8())
        .bind(ExtentState::Mutable.as_u8())
        .execute(&mut *tx)
        .await
        .context(DatabaseSnafu {
            message: "upsert sealed extent",
        })?;

        // Insert new active successor extent when provided (new_extent_id == 0 means SealedOnly).
        if new_extent_id.0 > 0 {
            sqlx::query(
                "INSERT IGNORE INTO extent (stream_id, extent_id, start_offset, end_offset, state, epoch) \
                 VALUES (?, ?, ?, ?, ?, ?)",
            )
            .bind(stream_id.0)
            .bind(new_extent_id.0 as i64)
            .bind(end_offset as i64)
            .bind(end_offset as i64)
            .bind(ExtentState::Mutable.as_u8())
            .bind(epoch.0 as i32)
            .execute(&mut *tx)
            .await
            .context(DatabaseSnafu {
                message: "insert new extent",
            })?;

            sqlx::query(
                "UPDATE stream_sequence SET next_extent_id = GREATEST(next_extent_id, ?) WHERE stream_id = ?",
            )
            .bind((new_extent_id.0 + 1) as i64)
            .bind(stream_id.0)
            .execute(&mut *tx)
            .await
            .context(DatabaseSnafu {
                message: "update stream_sequence",
            })?;
        }

        Self::advance_memory_trim_tx(&mut tx, stream_id, &row).await?;

        if let Some(blob) = producer_state
            && !blob.is_empty()
        {
            sqlx::query("UPDATE stream SET producer_state = ? WHERE stream_id = ?")
                .bind(blob)
                .bind(stream_id.0)
                .execute(&mut *tx)
                .await
                .context(DatabaseSnafu {
                    message: "checkpoint stream producer_state on UpdateExtentSealed",
                })?;
        }

        tx.commit()
            .await
            .context(DatabaseSnafu { message: "commit" })?;

        Ok(true)
    }

    /// Atomically seal `expected_epoch` in place (`SealedOnly`: no epoch bump
    /// and no successor `Active` extent) for `IsolateMode::Panic` when fewer
    /// than `RF/2 + 1` Alive peers remain to allocate a replacement replica set.
    ///
    /// Reconciles any autonomous predecessor extents, seals `sealed_extent_id`
    /// (Phase 2 recorded as a `Pending` SealOnly transition, clamping against any already-`Flushed` S3
    /// extent or `trim_offset`), and marks 0-record sealed extents `Flushed`.
    /// Returns `Ok(None)` if `stream.epoch` already advanced past `expected_epoch`.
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
        producer_state: &common::producer_state::ProducerStateUpdate,
    ) -> Result<Option<(ExtentId, u64)>, StorageError> {
        let mut conn = self.pool.acquire().await.context(DatabaseSnafu {
            message: "seal_epoch_only acquire connection",
        })?;
        let mut tx = conn.begin().await.context(DatabaseSnafu {
            message: "seal_epoch_only begin transaction",
        })?;

        let stream_row =
            sqlx::query("SELECT epoch, trim_offset, storage_class, cache_extents FROM stream WHERE stream_id = ? FOR UPDATE")
                .bind(stream_id.0)
                .fetch_optional(&mut *tx)
                .await
                .context(DatabaseSnafu {
                    message: "seal_epoch_only lock stream",
                })?;
        let Some(stream_row) = stream_row else {
            return common::errors::UnknownStreamSnafu { stream_id }.fail();
        };
        let current_epoch = Epoch(stream_row.get::<i32, _>("epoch") as u32);
        if current_epoch != expected_epoch {
            tx.commit().await.context(DatabaseSnafu {
                message: "seal_epoch_only commit stale",
            })?;
            return Ok(None);
        }
        let trim_offset = stream_row.get::<u64, _>("trim_offset");

        let (effective_sealed_eid, effective_end_offset, _max_reconciled_eid) =
            Self::seal_epoch_extents_tx(
                &mut tx,
                stream_id,
                expected_epoch,
                trim_offset,
                sealed_extent_id,
                end_offset,
                first_timestamp_ms,
                max_timestamp_ms,
                reconciled_extents,
            )
            .await?;

        Self::advance_memory_trim_tx(&mut tx, stream_id, &stream_row).await?;
        if let common::producer_state::ProducerStateUpdate::Replace(opt_blob) = producer_state {
            let truncated = match opt_blob.as_deref() {
                Some(blob) if !blob.is_empty() => {
                    common::producer_state::truncate_producer_state_blob(blob, effective_end_offset)
                        .map_err(|e| {
                            InternalSnafu {
                                message: format!(
                                    "corrupt producer_state during seal_epoch_only for stream {stream_id}: {e}"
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
                    message: "update stream producer_state on seal_epoch_only",
                })?;
        }

        // Persist the SealOnly transition (activation NotApplicable, Phase 2
        // Pending for the sealed tail) atomically with the seal above. This
        // replaces the former `stream.epoch_sealed = 1` bit: `StreamController` checks
        // for a SealOnly transition row for the current epoch instead.
        // Same as the bump path: a pruned or never-inserted sealed extent has no
        // row left to read, so Phase 2 redelivers the point range at the seal offset.
        let prev_start_offset: u64 =
            sqlx::query("SELECT start_offset FROM extent WHERE stream_id = ? AND extent_id = ?")
                .bind(stream_id.0)
                .bind(effective_sealed_eid.0 as i64)
                .fetch_optional(&mut *tx)
                .await
                .context(DatabaseSnafu {
                    message: "read sealed extent start for SealOnly transition insert",
                })?
                .map(|row| row.get::<i64, _>("start_offset").max(0) as u64)
                .unwrap_or(effective_end_offset)
                .min(effective_end_offset);
        Self::insert_transition_tx(
            &mut tx,
            stream_id,
            expected_epoch,
            super::TransitionKind::SealOnly,
            Some((
                effective_sealed_eid,
                prev_start_offset,
                effective_end_offset,
            )),
            None,
            super::ActivationState::NotApplicable,
            super::Phase2State::Pending,
            "seal_epoch_only",
        )
        .await?;

        tx.commit().await.context(DatabaseSnafu {
            message: "seal_epoch_only commit",
        })?;
        Ok(Some((effective_sealed_eid, effective_end_offset)))
    }

    /// Shared transactional extent-sealing core used by both
    /// `bump_epoch_and_seal_allocate_inner` and `seal_epoch_only`:
    /// - Enforces `prior_epoch_floor`, `trim_offset`, and `flushed_floor`
    ///   (advancing `effective_sealed_eid` whenever an already-`Flushed` extent
    ///   exceeds `clamped_end` — `CARBON-001`).
    /// - Reconciles autonomous predecessors at or before `effective_sealed_eid`.
    /// - Prunes superseded non-`Flushed` extents beyond `effective_sealed_eid` /
    ///   `effective_end_offset` (Step 3a).
    /// - Seals target & remaining extents (Phase 2 pending is persisted by the
    ///   caller's transition row), and marks
    ///   0-record sealed extents `Flushed` (Steps 3b–3d).
    #[allow(clippy::too_many_arguments)]
    pub(super) async fn seal_epoch_extents_tx(
        tx: &mut sqlx::Transaction<'_, sqlx::MySql>,
        stream_id: StreamId,
        expected_epoch: Epoch,
        trim_offset: u64,
        extent_id: ExtentId,
        end_offset: u64,
        first_timestamp_ms: u64,
        max_timestamp_ms: u64,
        reconciled_extents: &[(ExtentId, u64, u64, ExtentState, u64, u64)],
    ) -> Result<(ExtentId, u64, u32), StorageError> {
        // Step 2a: Ensure the sealed end_offset never regresses below any prior
        // epoch's recorded `end_offset` OR any already-Flushed durable S3 extent
        // in `expected_epoch` (`CARBON-001`).
        let prior_epoch_floor: u64 = sqlx::query(
            "SELECT MAX(end_offset) AS max_end FROM extent \
             WHERE stream_id = ? AND epoch < ?",
        )
        .bind(stream_id.0)
        .bind(expected_epoch.0 as i32)
        .fetch_one(&mut **tx)
        .await
        .context(DatabaseSnafu {
            message: "query prior epoch floor inside epoch seal tx",
        })?
        .try_get::<Option<i64>, _>("max_end")
        .ok()
        .flatten()
        .unwrap_or(0)
        .max(0) as u64;

        let flushed_floor = sqlx::query(
            "SELECT extent_id, end_offset FROM extent \
             WHERE stream_id = ? AND epoch = ? AND state = ? AND end_offset > start_offset \
             ORDER BY end_offset DESC, extent_id DESC LIMIT 1",
        )
        .bind(stream_id.0)
        .bind(expected_epoch.0 as i32)
        .bind(ExtentState::Flushed.as_u8())
        .fetch_optional(&mut **tx)
        .await
        .context(DatabaseSnafu {
            message: "query flushed floor inside epoch seal tx",
        })?;

        let existing_max_eid: u32 = sqlx::query(
            "SELECT COALESCE(MAX(extent_id), 0) AS max_eid FROM extent WHERE stream_id = ?",
        )
        .bind(stream_id.0)
        .fetch_one(&mut **tx)
        .await
        .context(DatabaseSnafu {
            message: "query max extent_id inside epoch seal tx",
        })?
        .try_get::<i64, _>("max_eid")
        .unwrap_or(0)
        .max(0) as u32;

        let clamped_end = end_offset.max(prior_epoch_floor).max(trim_offset);
        let max_flushed_end = flushed_floor
            .as_ref()
            .map(|row| row.get::<i64, _>("end_offset").max(0) as u64)
            .unwrap_or(0);
        let (effective_sealed_eid, effective_end_offset) = match flushed_floor {
            Some(row) => {
                let flushed_eid = ExtentId(row.get::<i64, _>("extent_id") as u32);
                let flushed_end = row.get::<i64, _>("end_offset").max(0) as u64;
                if flushed_end > clamped_end {
                    log::warn!(
                        "seal_epoch_extents_tx: clamping stream {} epoch {} seal end_offset {} up to Flushed extent {} end_offset {}",
                        stream_id,
                        expected_epoch,
                        clamped_end,
                        flushed_eid,
                        flushed_end
                    );
                    (ExtentId(flushed_eid.0.max(extent_id.0)), flushed_end)
                } else {
                    (extent_id, clamped_end)
                }
            }
            None => (extent_id, clamped_end),
        };

        // ISO-4: If `effective_sealed_eid` itself is already `Flushed` in
        // `expected_epoch`, its S3 object and `[start_offset, end_offset)` are
        // immutable (Step 3b only updates `Active`/`Sealed` rows). Never advance
        // `effective_end_offset` past an already-Flushed tail extent (e.g., when
        // a Primary's shutdown `SealedOnly` upload at quorum-committed `X`
        // commits before a Secondary fallback seal resolves unacked `Y > X`),
        // which would leave a permanent `[X, Y)` offset hole before `Epoch(E+1)`.
        let target_flushed_end: Option<u64> = sqlx::query(
            "SELECT end_offset FROM extent \
             WHERE stream_id = ? AND epoch = ? AND extent_id = ? AND state = ?",
        )
        .bind(stream_id.0)
        .bind(expected_epoch.0 as i32)
        .bind(effective_sealed_eid.0 as i64)
        .bind(ExtentState::Flushed.as_u8())
        .fetch_optional(&mut **tx)
        .await
        .context(DatabaseSnafu {
            message: "query target flushed end inside epoch seal tx",
        })?
        .map(|r| r.get::<i64, _>("end_offset").max(0) as u64);

        let effective_end_offset = match target_flushed_end {
            Some(flushed_end) if effective_end_offset > flushed_end => {
                let capped = flushed_end
                    .max(max_flushed_end)
                    .max(prior_epoch_floor)
                    .max(trim_offset);
                log::warn!(
                    "seal_epoch_extents_tx: clamping stream {} epoch {} seal end_offset {} down to immutable Flushed extent {} end_offset {}",
                    stream_id,
                    expected_epoch,
                    effective_end_offset,
                    effective_sealed_eid,
                    capped
                );
                capped
            }
            _ => effective_end_offset,
        };
        let clamped_end = clamped_end.min(effective_end_offset);

        // Step 2b: Atomically reconcile any autonomous predecessor/sealed extents
        // from `expected_epoch` at or before `effective_sealed_eid` inside the same
        // transaction so DB errors abort the seal without bumping `stream.epoch` (ISSUE3-002).
        let mut max_reconciled_eid = effective_sealed_eid.0.max(existing_max_eid);
        for (rec_eid, rec_start, rec_end, _rec_state, rec_min_ts, rec_max_ts) in reconciled_extents
        {
            if rec_eid.0 > effective_sealed_eid.0 {
                continue;
            }
            if *rec_eid != effective_sealed_eid && *rec_start >= effective_end_offset {
                continue;
            }
            if rec_eid.0 > max_reconciled_eid {
                max_reconciled_eid = rec_eid.0;
            }
            let clamped_rec_end = if *rec_eid == effective_sealed_eid {
                effective_end_offset
            } else {
                (*rec_end).min(effective_end_offset)
            };
            Self::upsert_reconciled_extent_tx(
                tx,
                stream_id,
                expected_epoch,
                *rec_eid,
                *rec_start,
                clamped_rec_end,
                *rec_min_ts,
                *rec_max_ts,
                "reconcile extent inside epoch seal tx",
            )
            .await?;
        }

        // Step 3a: Prune any non-Flushed phantom/superseded extents in
        // `expected_epoch` beyond `effective_sealed_eid` or starting above the
        // resolved `effective_end_offset` (`CARBON-001`).
        sqlx::query(
            "DELETE FROM extent \
             WHERE stream_id = ? AND epoch = ? AND state != ? \
               AND ( \
                 extent_id > ? \
                 OR start_offset > ? \
                 OR (extent_id != ? AND start_offset = ?) \
               )",
        )
        .bind(stream_id.0)
        .bind(expected_epoch.0 as i32)
        .bind(ExtentState::Flushed.as_u8())
        .bind(effective_sealed_eid.0 as i64)
        .bind(effective_end_offset as i64)
        .bind(effective_sealed_eid.0 as i64)
        .bind(effective_end_offset as i64)
        .execute(&mut **tx)
        .await
        .context(DatabaseSnafu {
            message: "prune superseded non-flushed extents in sealed epoch",
        })?;

        // Step 3b: Seal the resolved target extent (`extent_id`) at `clamped_end`
        // (Phase 2 pending for `effective_sealed_eid` is persisted by the caller's
        // transition row, even if already
        // Flushed) so Phase 2 `SealExtentNodeCommit` is durably retried until every
        // live old replica fences the epoch and prunes superseded extents.
        sqlx::query(
            "UPDATE extent \
             SET state = ?, \
                 end_offset = GREATEST(start_offset, ?), \
                 first_timestamp = IF(GREATEST(start_offset, ?) > start_offset, ?, first_timestamp), \
                 max_timestamp = IF(GREATEST(start_offset, ?) > start_offset, ?, max_timestamp), \
                 immutable_at = IFNULL(immutable_at, NOW(3)) \
             WHERE stream_id = ? AND extent_id = ? AND state IN (?, ?)",
        )
        .bind(ExtentState::Immutable.as_u8())
        .bind(clamped_end as i64)
        .bind(clamped_end as i64)
        .bind(first_timestamp_ms)
        .bind(clamped_end as i64)
        .bind(max_timestamp_ms)
        .bind(stream_id.0)
        .bind(extent_id.0 as i64)
        .bind(ExtentState::Mutable.as_u8())
        .bind(ExtentState::Immutable.as_u8())
        .execute(&mut **tx)
        .await
        .context(DatabaseSnafu {
            message: "seal target extent",
        })?;

        // Phase 2 pending delivery is recorded by the caller's epoch_transition
        // row (created in the same tx), not on the extent row.

        // Step 3c: Seal any remaining Active extents in `expected_epoch` and clamp
        // all non-Flushed extents in `expected_epoch` to `<= effective_end_offset`
        // so extent ranges are strictly disjoint and monotonic (`CARBON-001`).
        sqlx::query(
            "UPDATE extent \
             SET state = ?, \
                 end_offset = GREATEST(start_offset, LEAST(end_offset, ?)), \
                 immutable_at = IFNULL(immutable_at, NOW(3)) \
             WHERE stream_id = ? AND epoch = ? AND state IN (?, ?)",
        )
        .bind(ExtentState::Immutable.as_u8())
        .bind(effective_end_offset as i64)
        .bind(stream_id.0)
        .bind(expected_epoch.0 as i32)
        .bind(ExtentState::Mutable.as_u8())
        .bind(ExtentState::Immutable.as_u8())
        .execute(&mut **tx)
        .await
        .context(DatabaseSnafu {
            message: "seal and clamp remaining extents at old epoch",
        })?;

        // Step 3d: Empty (0-record) sealed extents have nothing to upload to S3;
        // mark them Flushed directly (s3_key = NULL) so the stale-flush DR scanner
        // never retries them indefinitely (#13).
        sqlx::query(
            "UPDATE extent SET state = ?, flushed_at = IFNULL(flushed_at, NOW(3)) \
             WHERE stream_id = ? AND epoch = ? AND state = ? AND start_offset = end_offset",
        )
        .bind(ExtentState::Flushed.as_u8())
        .bind(stream_id.0)
        .bind(expected_epoch.0 as i32)
        .bind(ExtentState::Immutable.as_u8())
        .execute(&mut **tx)
        .await
        .context(DatabaseSnafu {
            message: "mark empty sealed extents flushed",
        })?;

        Ok((
            effective_sealed_eid,
            effective_end_offset,
            max_reconciled_eid,
        ))
    }
}
