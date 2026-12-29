use common::errors::{DatabaseSnafu, InternalSnafu, StorageError};
use common::types::{Epoch, ExtentId, StreamId};
use log::warn;
use snafu::ResultExt;
use sqlx::{Acquire, Row};

use super::{
    ActivationState, EpochTransitionEventRow, EpochTransitionRow, MySqlMetadataBackend,
    Phase2State, StaleExtentRow, TransitionAxis, TransitionKind, can_transition_activation,
    can_transition_phase2,
};
use crate::metadata::types::{ActivationCas, TransitionEvent, TransitionSpec};

/// Bound free-form text to its column width (in characters). Registration
/// errors flow through `e.to_string()` unbounded; storing an over-long value
/// would fail the CAS update in strict mode and strand the row.
fn truncate_to_chars(value: &str, max_chars: usize) -> String {
    if value.chars().count() <= max_chars {
        return value.to_string();
    }
    value.chars().take(max_chars).collect()
}

fn map_transition_row(r: &sqlx::mysql::MySqlRow) -> Result<EpochTransitionRow, StorageError> {
    // Unknown stored enum values fail the read instead of being coerced to a
    // terminal state, which would silently drop the row from the sweep.
    let kind_raw = r.get::<u8, _>("kind");
    let kind = TransitionKind::from_u8(kind_raw).ok_or_else(|| {
        InternalSnafu {
            message: format!("unknown epoch_transition kind {kind_raw}"),
        }
        .build()
    })?;
    let activation_raw = r.get::<u8, _>("activation_state");
    let activation = ActivationState::from_u8(activation_raw).ok_or_else(|| {
        InternalSnafu {
            message: format!("unknown epoch_transition activation_state {activation_raw}"),
        }
        .build()
    })?;
    let phase2_raw = r.get::<u8, _>("phase2_state");
    let phase2 = Phase2State::from_u8(phase2_raw).ok_or_else(|| {
        InternalSnafu {
            message: format!("unknown epoch_transition phase2_state {phase2_raw}"),
        }
        .build()
    })?;
    Ok(EpochTransitionRow {
        id: r.get::<u64, _>("id"),
        stream_id: StreamId(r.get::<u32, _>("stream_id")),
        epoch: Epoch(r.get::<i32, _>("epoch") as u32),
        kind,
        prev_extent_id: r
            .try_get::<Option<i64>, _>("prev_extent_id")
            .ok()
            .flatten()
            .map(|v| ExtentId(v.max(0) as u32)),
        prev_start_offset: r
            .try_get::<Option<u64>, _>("prev_start_offset")
            .ok()
            .flatten(),
        prev_end_offset: r
            .try_get::<Option<u64>, _>("prev_end_offset")
            .ok()
            .flatten(),
        new_extent_id: r
            .try_get::<Option<i64>, _>("new_extent_id")
            .ok()
            .flatten()
            .map(|v| ExtentId(v.max(0) as u32)),
        activation,
        phase2,
        register_attempts: r.get::<u32, _>("register_attempts"),
        phase2_attempts: r.get::<u32, _>("phase2_attempts"),
        last_error: r.try_get::<Option<String>, _>("last_error").ok().flatten(),
        owner: r.try_get::<Option<String>, _>("owner").ok().flatten(),
        version: r.get::<u32, _>("version"),
        activation_version: r.get::<u32, _>("activation_version"),
        phase2_version: r.get::<u32, _>("phase2_version"),
        updated_age_secs: r.try_get::<i64, _>("updated_age_secs").unwrap_or(0).max(0),
        updated_age_ms: r.try_get::<i64, _>("updated_age_ms").unwrap_or(0).max(0),
        created_age_ms: r.try_get::<i64, _>("created_age_ms").unwrap_or(0).max(0),
        lease_age_ms: r.try_get::<i64, _>("lease_age_ms").unwrap_or(0).max(0),
    })
}

async fn insert_event_tx(
    tx: &mut sqlx::Transaction<'_, sqlx::MySql>,
    event: &TransitionEvent<'_>,
) -> Result<(), StorageError> {
    sqlx::query(
        "INSERT INTO epoch_transition_event \
         (stream_id, epoch, kind, axis, from_state, to_state, reason, actor) \
         VALUES (?, ?, ?, ?, ?, ?, ?, ?)",
    )
    .bind(event.stream_id.0)
    .bind(event.epoch.0 as i32)
    .bind(event.kind.as_u8())
    .bind(event.axis.as_u8())
    .bind(event.from_state)
    .bind(event.to_state)
    .bind(truncate_to_chars(event.reason, 512))
    .bind(truncate_to_chars(event.actor, 256))
    .execute(&mut **tx)
    .await
    .context(DatabaseSnafu {
        message: "insert epoch_transition_event",
    })?;
    Ok(())
}

impl MySqlMetadataBackend {
    /// Insert an epoch-transition row inside an existing transaction.
    ///
    /// Phase 2 ownership rule: when the requested `phase2` is `Pending` and a
    /// predecessor extent is given, if another transition row (e.g. the
    /// predecessor epoch's `SealOnly` row, or a superseded unready row) already
    /// owns Phase 2 delivery for the same extent, this row is born
    /// `NotApplicable` so exactly one row drives that delivery. Idempotent:
    /// returns `Ok(false)` without writing events when the
    /// `(stream_id, epoch, kind)` row already exists.
    pub(super) async fn insert_transition_tx(
        tx: &mut sqlx::Transaction<'_, sqlx::MySql>,
        spec: &TransitionSpec<'_>,
    ) -> Result<Option<EpochTransitionRow>, StorageError> {
        let TransitionSpec {
            stream_id,
            epoch,
            kind,
            prev,
            new_extent_id,
            activation,
            phase2,
            actor,
        } = *spec;
        let mut effective_phase2 = phase2;
        if phase2 == Phase2State::Pending
            && let Some((prev_eid, _, _)) = prev
        {
            let owned = sqlx::query(
                "SELECT EXISTS ( \
                     SELECT 1 FROM epoch_transition \
                     WHERE stream_id = ? AND prev_extent_id = ? AND phase2_state = 1 \
                 ) AS owned",
            )
            .bind(stream_id.0)
            .bind(prev_eid.0 as i64)
            .fetch_one(&mut **tx)
            .await
            .context(DatabaseSnafu {
                message: "check phase2 ownership inside transition insert tx",
            })?
            .get::<i64, _>("owned")
                != 0;
            if owned {
                effective_phase2 = Phase2State::NotApplicable;
            }
        }

        let res = sqlx::query(
            "INSERT INTO epoch_transition \
             (stream_id, epoch, kind, prev_extent_id, prev_start_offset, prev_end_offset, \
              new_extent_id, activation_state, phase2_state) \
             VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?) \
             ON DUPLICATE KEY UPDATE id = id",
        )
        .bind(stream_id.0)
        .bind(epoch.0 as i32)
        .bind(kind.as_u8())
        .bind(prev.map(|(e, _, _)| e.0 as i64))
        .bind(prev.map(|(_, s, _)| s))
        .bind(prev.map(|(_, _, e)| e))
        .bind(new_extent_id.map(|e| e.0 as i64))
        .bind(activation.as_u8())
        .bind(effective_phase2.as_u8())
        .execute(&mut **tx)
        .await
        .context(DatabaseSnafu {
            message: "insert epoch_transition",
        })?;
        if res.rows_affected() == 0 {
            return Ok(None);
        }
        let inserted_id = res.last_insert_id();

        insert_event_tx(
            tx,
            &TransitionEvent {
                stream_id,
                epoch,
                kind,
                axis: TransitionAxis::Activation,
                from_state: activation.as_u8(),
                to_state: activation.as_u8(),
                reason: "created",
                actor,
            },
        )
        .await?;
        if effective_phase2 != Phase2State::NotApplicable {
            insert_event_tx(
                tx,
                &TransitionEvent {
                    stream_id,
                    epoch,
                    kind,
                    axis: TransitionAxis::Phase2,
                    from_state: effective_phase2.as_u8(),
                    to_state: effective_phase2.as_u8(),
                    reason: "created",
                    actor,
                },
            )
            .await?;
        }
        Ok(Some(EpochTransitionRow {
            id: inserted_id,
            stream_id,
            epoch,
            kind,
            prev_extent_id: prev.map(|(e, _, _)| e),
            prev_start_offset: prev.map(|(_, s, _)| s),
            prev_end_offset: prev.map(|(_, _, e)| e),
            new_extent_id,
            activation,
            phase2: effective_phase2,
            register_attempts: 0,
            phase2_attempts: 0,
            last_error: None,
            owner: None,
            version: 0,
            activation_version: 0,
            phase2_version: 0,
            updated_age_secs: 0,
            updated_age_ms: 0,
            created_age_ms: 0,
            lease_age_ms: 0,
        }))
    }

    /// Lock and fetch a transition row by key inside `tx` (None when absent).
    pub(super) async fn lock_transition_tx(
        tx: &mut sqlx::Transaction<'_, sqlx::MySql>,
        stream_id: StreamId,
        epoch: Epoch,
        kind: TransitionKind,
    ) -> Result<Option<EpochTransitionRow>, StorageError> {
        let row = sqlx::query(
            "SELECT id, stream_id, epoch, kind, prev_extent_id, prev_start_offset, \
                    prev_end_offset, new_extent_id, activation_state, phase2_state, \
                    register_attempts, phase2_attempts, last_error, owner, version, \
                    activation_version, phase2_version, \
                    TIMESTAMPDIFF(SECOND, updated_at, NOW(3)) AS updated_age_secs, \
                    TIMESTAMPDIFF(MICROSECOND, updated_at, NOW(3)) DIV 1000 AS updated_age_ms, \
                    TIMESTAMPDIFF(MICROSECOND, created_at, NOW(3)) DIV 1000 AS created_age_ms, \
                    TIMESTAMPDIFF(MICROSECOND, lease_updated_at, NOW(3)) DIV 1000 AS lease_age_ms \
             FROM epoch_transition \
             WHERE stream_id = ? AND epoch = ? AND kind = ? FOR UPDATE",
        )
        .bind(stream_id.0)
        .bind(epoch.0 as i32)
        .bind(kind.as_u8())
        .fetch_optional(&mut **tx)
        .await
        .context(DatabaseSnafu {
            message: "lock epoch_transition row",
        })?;
        row.as_ref().map(map_transition_row).transpose()
    }

    pub(super) async fn apply_activation_cas_tx(
        tx: &mut sqlx::Transaction<'_, sqlx::MySql>,
        locked: &EpochTransitionRow,
        cas: &ActivationCas<'_>,
    ) -> Result<bool, StorageError> {
        let to = cas.to;
        if !can_transition_activation(locked.activation, to) {
            warn!(
                "epoch_transition illegal activation {} -> {} for stream {} epoch {} kind {:?} (version {})",
                locked.activation.as_u8(),
                to.as_u8(),
                locked.stream_id,
                locked.epoch,
                locked.kind,
                locked.version
            );
            return Ok(false);
        }
        // `owner` / `last_error` use: flag 0 = keep, 1 = set to bound value (may be NULL).
        let (owner_flag, owner_val): (u8, Option<String>) = match &cas.owner {
            Some(Some(v)) => (1, Some(truncate_to_chars(v, 256))),
            Some(None) => (1, None),
            None => (0, None),
        };
        let (error_flag, error_val): (u8, Option<String>) = match &cas.last_error {
            Some(Some(v)) => (1, Some(truncate_to_chars(v, 1024))),
            Some(None) => (1, None),
            None => (0, None),
        };
        let res = sqlx::query(
            "UPDATE epoch_transition \
             SET activation_state = ?, activation_version = activation_version + 1, \
                 version = version + 1, \
                 owner = IF(? = 1, ?, owner), \
                 last_error = IF(? = 1, ?, last_error), \
                 register_attempts = register_attempts + ? \
             WHERE id = ? AND activation_version = ? AND activation_state = ?",
        )
        .bind(to.as_u8())
        .bind(owner_flag)
        .bind(owner_val)
        .bind(error_flag)
        .bind(error_val)
        .bind(cas.register_attempt_inc)
        .bind(locked.id)
        .bind(locked.activation_version)
        .bind(locked.activation.as_u8())
        .execute(&mut **tx)
        .await
        .context(DatabaseSnafu {
            message: "CAS epoch_transition activation",
        })?;
        if res.rows_affected() == 0 {
            return Ok(false);
        }
        insert_event_tx(
            tx,
            &TransitionEvent {
                stream_id: locked.stream_id,
                epoch: locked.epoch,
                kind: locked.kind,
                axis: TransitionAxis::Activation,
                from_state: locked.activation.as_u8(),
                to_state: to.as_u8(),
                reason: cas.reason,
                actor: cas.actor,
            },
        )
        .await?;
        Ok(true)
    }

    async fn apply_phase2_cas_tx(
        tx: &mut sqlx::Transaction<'_, sqlx::MySql>,
        locked: &EpochTransitionRow,
        to: Phase2State,
        last_error: Option<Option<String>>,
        attempt_inc: u32,
        reason: &str,
        actor: &str,
    ) -> Result<bool, StorageError> {
        if locked.phase2 != to && !can_transition_phase2(locked.phase2, to) {
            warn!(
                "epoch_transition illegal phase2 {} -> {} for stream {} epoch {} kind {:?} (version {})",
                locked.phase2.as_u8(),
                to.as_u8(),
                locked.stream_id,
                locked.epoch,
                locked.kind,
                locked.version
            );
            return Ok(false);
        }
        let (error_flag, error_val): (u8, Option<String>) = match &last_error {
            Some(Some(v)) => (1, Some(truncate_to_chars(v, 1024))),
            Some(None) => (1, None),
            None => (0, None),
        };
        // Phase 2 CAS guards on phase2_version only and never touches
        // lease_updated_at, so it cannot disturb an in-flight registration.
        let res = sqlx::query(
            "UPDATE epoch_transition \
             SET phase2_state = ?, phase2_version = phase2_version + 1, \
                 version = version + 1, \
                 phase2_attempts = phase2_attempts + ?, \
                 last_error = IF(? = 1, ?, last_error) \
             WHERE id = ? AND phase2_version = ? AND phase2_state = ?",
        )
        .bind(to.as_u8())
        .bind(attempt_inc)
        .bind(error_flag)
        .bind(error_val)
        .bind(locked.id)
        .bind(locked.phase2_version)
        .bind(locked.phase2.as_u8())
        .execute(&mut **tx)
        .await
        .context(DatabaseSnafu {
            message: "CAS epoch_transition phase2",
        })?;
        if res.rows_affected() == 0 {
            return Ok(false);
        }
        insert_event_tx(
            tx,
            &TransitionEvent {
                stream_id: locked.stream_id,
                epoch: locked.epoch,
                kind: locked.kind,
                axis: TransitionAxis::Phase2,
                from_state: locked.phase2.as_u8(),
                to_state: to.as_u8(),
                reason,
                actor,
            },
        )
        .await?;
        Ok(true)
    }

    /// Fetch one transition row by key.
    pub async fn get_transition(
        &self,
        stream_id: StreamId,
        epoch: Epoch,
        kind: TransitionKind,
    ) -> Result<Option<EpochTransitionRow>, StorageError> {
        let row = sqlx::query(
            "SELECT id, stream_id, epoch, kind, prev_extent_id, prev_start_offset, \
                    prev_end_offset, new_extent_id, activation_state, phase2_state, \
                    register_attempts, phase2_attempts, last_error, owner, version, \
                    activation_version, phase2_version, \
                    TIMESTAMPDIFF(SECOND, updated_at, NOW(3)) AS updated_age_secs, \
                    TIMESTAMPDIFF(MICROSECOND, updated_at, NOW(3)) DIV 1000 AS updated_age_ms, \
                    TIMESTAMPDIFF(MICROSECOND, created_at, NOW(3)) DIV 1000 AS created_age_ms, \
                    TIMESTAMPDIFF(MICROSECOND, lease_updated_at, NOW(3)) DIV 1000 AS lease_age_ms \
             FROM epoch_transition \
             WHERE stream_id = ? AND epoch = ? AND kind = ?",
        )
        .bind(stream_id.0)
        .bind(epoch.0 as i32)
        .bind(kind.as_u8())
        .fetch_optional(&self.pool)
        .await
        .context(DatabaseSnafu {
            message: "get epoch_transition",
        })?;
        row.as_ref().map(map_transition_row).transpose()
    }

    /// Fetch the `Advance` transition that created `epoch`, if any.
    pub async fn get_advance_transition(
        &self,
        stream_id: StreamId,
        epoch: Epoch,
    ) -> Result<Option<EpochTransitionRow>, StorageError> {
        self.get_transition(stream_id, epoch, TransitionKind::Advance)
            .await
    }

    /// Fetch the `Advance` transition whose successor extent is `new_extent_id`.
    pub async fn get_transition_by_new_extent(
        &self,
        stream_id: StreamId,
        new_extent_id: ExtentId,
    ) -> Result<Option<EpochTransitionRow>, StorageError> {
        let row = sqlx::query(
            "SELECT id, stream_id, epoch, kind, prev_extent_id, prev_start_offset, \
                    prev_end_offset, new_extent_id, activation_state, phase2_state, \
                    register_attempts, phase2_attempts, last_error, owner, version, \
                    activation_version, phase2_version, \
                    TIMESTAMPDIFF(SECOND, updated_at, NOW(3)) AS updated_age_secs, \
                    TIMESTAMPDIFF(MICROSECOND, updated_at, NOW(3)) DIV 1000 AS updated_age_ms, \
                    TIMESTAMPDIFF(MICROSECOND, created_at, NOW(3)) DIV 1000 AS created_age_ms, \
                    TIMESTAMPDIFF(MICROSECOND, lease_updated_at, NOW(3)) DIV 1000 AS lease_age_ms \
             FROM epoch_transition \
             WHERE stream_id = ? AND new_extent_id = ? AND kind = 0 \
             ORDER BY epoch DESC LIMIT 1",
        )
        .bind(stream_id.0)
        .bind(new_extent_id.0 as i64)
        .fetch_optional(&self.pool)
        .await
        .context(DatabaseSnafu {
            message: "get epoch_transition by new extent",
        })?;
        row.as_ref().map(map_transition_row).transpose()
    }

    /// List non-terminal transitions oldest-first (reconciler sweep).
    pub async fn list_non_terminal_transitions(
        &self,
        limit: u32,
    ) -> Result<Vec<EpochTransitionRow>, StorageError> {
        let rows = sqlx::query(
            "SELECT id, stream_id, epoch, kind, prev_extent_id, prev_start_offset, \
                    prev_end_offset, new_extent_id, activation_state, phase2_state, \
                    register_attempts, phase2_attempts, last_error, owner, version, \
                    activation_version, phase2_version, \
                    TIMESTAMPDIFF(SECOND, updated_at, NOW(3)) AS updated_age_secs, \
                    TIMESTAMPDIFF(MICROSECOND, updated_at, NOW(3)) DIV 1000 AS updated_age_ms, \
                    TIMESTAMPDIFF(MICROSECOND, created_at, NOW(3)) DIV 1000 AS created_age_ms, \
                    TIMESTAMPDIFF(MICROSECOND, lease_updated_at, NOW(3)) DIV 1000 AS lease_age_ms \
             FROM epoch_transition \
             WHERE activation_state = ? OR phase2_state = ? \
             ORDER BY updated_at ASC LIMIT ?",
        )
        .bind(ActivationState::Pending.as_u8())
        .bind(Phase2State::Pending.as_u8())
        .bind(limit)
        .fetch_all(&self.pool)
        .await
        .context(DatabaseSnafu {
            message: "list non-terminal epoch_transitions",
        })?;
        let mut out = Vec::with_capacity(rows.len());
        for r in &rows {
            out.push(map_transition_row(r)?);
        }
        Ok(out)
    }

    /// List transitions for a stream, newest epoch first (diagnosis/lsctl).
    pub async fn list_transitions_for_stream(
        &self,
        stream_id: StreamId,
        limit: u32,
    ) -> Result<Vec<EpochTransitionRow>, StorageError> {
        let rows = sqlx::query(
            "SELECT id, stream_id, epoch, kind, prev_extent_id, prev_start_offset, \
                    prev_end_offset, new_extent_id, activation_state, phase2_state, \
                    register_attempts, phase2_attempts, last_error, owner, version, \
                    activation_version, phase2_version, \
                    TIMESTAMPDIFF(SECOND, updated_at, NOW(3)) AS updated_age_secs, \
                    TIMESTAMPDIFF(MICROSECOND, updated_at, NOW(3)) DIV 1000 AS updated_age_ms, \
                    TIMESTAMPDIFF(MICROSECOND, created_at, NOW(3)) DIV 1000 AS created_age_ms, \
                    TIMESTAMPDIFF(MICROSECOND, lease_updated_at, NOW(3)) DIV 1000 AS lease_age_ms \
             FROM epoch_transition \
             WHERE stream_id = ? ORDER BY epoch DESC, kind ASC LIMIT ?",
        )
        .bind(stream_id.0)
        .bind(limit)
        .fetch_all(&self.pool)
        .await
        .context(DatabaseSnafu {
            message: "list epoch_transitions for stream",
        })?;
        let mut out = Vec::with_capacity(rows.len());
        for r in &rows {
            out.push(map_transition_row(r)?);
        }
        Ok(out)
    }

    /// Recent events for one transition, newest first.
    pub async fn get_transition_events(
        &self,
        stream_id: StreamId,
        epoch: Epoch,
        kind: TransitionKind,
        limit: u32,
    ) -> Result<Vec<EpochTransitionEventRow>, StorageError> {
        let rows = sqlx::query(
            "SELECT axis, from_state, to_state, reason, actor, \
                    TIMESTAMPDIFF(SECOND, created_at, NOW(3)) AS created_age_secs \
             FROM epoch_transition_event \
             WHERE stream_id = ? AND epoch = ? AND kind = ? \
             ORDER BY id DESC LIMIT ?",
        )
        .bind(stream_id.0)
        .bind(epoch.0 as i32)
        .bind(kind.as_u8())
        .bind(limit)
        .fetch_all(&self.pool)
        .await
        .context(DatabaseSnafu {
            message: "get epoch_transition events",
        })?;
        let mut out = Vec::with_capacity(rows.len());
        for r in &rows {
            let axis_raw = r.get::<u8, _>("axis");
            let axis = TransitionAxis::from_u8(axis_raw).ok_or_else(|| {
                InternalSnafu {
                    message: format!("unknown epoch_transition_event axis {axis_raw}"),
                }
                .build()
            })?;
            out.push(EpochTransitionEventRow {
                axis,
                from_state: r.get::<u8, _>("from_state"),
                to_state: r.get::<u8, _>("to_state"),
                reason: r.try_get::<Option<String>, _>("reason").ok().flatten(),
                actor: r.try_get::<Option<String>, _>("actor").ok().flatten(),
                created_age_secs: r.try_get::<i64, _>("created_age_secs").unwrap_or(0).max(0),
            });
        }
        Ok(out)
    }

    /// Whether the `Advance` transition for `epoch` is `Ready` (client-visible).
    pub async fn is_epoch_ready(
        &self,
        stream_id: StreamId,
        epoch: Epoch,
    ) -> Result<bool, StorageError> {
        let row = sqlx::query(
            "SELECT EXISTS ( \
                 SELECT 1 FROM epoch_transition \
                 WHERE stream_id = ? AND epoch = ? AND kind = 0 AND activation_state = ? \
             ) AS ready",
        )
        .bind(stream_id.0)
        .bind(epoch.0 as i32)
        .bind(ActivationState::Ready.as_u8())
        .fetch_one(&self.pool)
        .await
        .context(DatabaseSnafu {
            message: "check epoch activation ready",
        })?;
        Ok(row.get::<i64, _>("ready") != 0)
    }

    /// Whether a `SealOnly` transition exists for `(stream_id, epoch)` — the
    /// replacement for the former `stream.epoch_sealed` bit.
    pub async fn has_seal_only_transition(
        &self,
        stream_id: StreamId,
        epoch: Epoch,
    ) -> Result<bool, StorageError> {
        let row = sqlx::query(
            "SELECT EXISTS ( \
                 SELECT 1 FROM epoch_transition \
                 WHERE stream_id = ? AND epoch = ? AND kind = 1 \
             ) AS sealed_only",
        )
        .bind(stream_id.0)
        .bind(epoch.0 as i32)
        .fetch_one(&self.pool)
        .await
        .context(DatabaseSnafu {
            message: "check seal-only transition",
        })?;
        Ok(row.get::<i64, _>("sealed_only") != 0)
    }

    /// Record a failed registration attempt on a `Pending` transition (stays
    /// `Pending`, increments `register_attempts` + `activation_version`, stores
    /// the error). Returns `false` on CAS miss.
    pub async fn record_activation_failure(
        &self,
        row: &EpochTransitionRow,
        error: &str,
        reason: &str,
        actor: &str,
    ) -> Result<bool, StorageError> {
        let mut conn = self.pool.acquire().await.context(DatabaseSnafu {
            message: "record_activation_failure acquire",
        })?;
        let mut tx = conn.begin().await.context(DatabaseSnafu {
            message: "record_activation_failure begin",
        })?;
        let Some(locked) =
            Self::lock_transition_tx(&mut tx, row.stream_id, row.epoch, row.kind).await?
        else {
            tx.commit().await.context(DatabaseSnafu {
                message: "record_activation_failure commit",
            })?;
            return Ok(false);
        };
        if locked.activation_version != row.activation_version
            || locked.activation != ActivationState::Pending
        {
            tx.commit().await.context(DatabaseSnafu {
                message: "record_activation_failure commit",
            })?;
            return Ok(false);
        }
        let ok = Self::apply_activation_cas_tx(
            &mut tx,
            &locked,
            &ActivationCas {
                to: ActivationState::Pending,
                owner: Some(None),
                last_error: Some(Some(error.to_string())),
                register_attempt_inc: 1,
                reason,
                actor,
            },
        )
        .await?;
        tx.commit().await.context(DatabaseSnafu {
            message: "record_activation_failure commit",
        })?;
        Ok(ok)
    }

    /// Supersede a non-terminal activation (winner/reallocation advanced the
    /// epoch). Returns `false` on CAS miss.
    pub async fn supersede_activation(
        &self,
        row: &EpochTransitionRow,
        reason: &str,
        actor: &str,
    ) -> Result<bool, StorageError> {
        let mut conn = self.pool.acquire().await.context(DatabaseSnafu {
            message: "supersede_activation acquire",
        })?;
        let mut tx = conn.begin().await.context(DatabaseSnafu {
            message: "supersede_activation begin",
        })?;
        let Some(locked) =
            Self::lock_transition_tx(&mut tx, row.stream_id, row.epoch, row.kind).await?
        else {
            tx.commit().await.context(DatabaseSnafu {
                message: "supersede_activation commit",
            })?;
            return Ok(false);
        };
        if locked.activation_version != row.activation_version {
            tx.commit().await.context(DatabaseSnafu {
                message: "supersede_activation commit",
            })?;
            return Ok(false);
        }
        let ok = Self::apply_activation_cas_tx(
            &mut tx,
            &locked,
            &ActivationCas {
                to: ActivationState::Superseded,
                owner: Some(None),
                last_error: None,
                register_attempt_inc: 0,
                reason,
                actor,
            },
        )
        .await?;
        tx.commit().await.context(DatabaseSnafu {
            message: "supersede_activation commit",
        })?;
        Ok(ok)
    }

    /// Atomically move a claimed transition to `Ready`, only if the stream is
    /// still at the transition's epoch (same stream-row lock order as the bump
    /// tx). If the stream advanced, supersedes the row instead and returns
    /// `false`. Idempotent `true` when already `Ready` and still current.
    pub async fn mark_ready_if_current(
        &self,
        row: &EpochTransitionRow,
    ) -> Result<bool, StorageError> {
        let mut conn = self.pool.acquire().await.context(DatabaseSnafu {
            message: "mark_ready_if_current acquire",
        })?;
        let mut tx = conn.begin().await.context(DatabaseSnafu {
            message: "mark_ready_if_current begin",
        })?;

        let stream_row = sqlx::query("SELECT epoch FROM stream WHERE stream_id = ? FOR UPDATE")
            .bind(row.stream_id.0)
            .fetch_optional(&mut *tx)
            .await
            .context(DatabaseSnafu {
                message: "mark_ready_if_current lock stream",
            })?;
        let Some(stream_row) = stream_row else {
            tx.commit().await.context(DatabaseSnafu {
                message: "mark_ready_if_current commit",
            })?;
            return Ok(false);
        };
        let current_epoch = Epoch(stream_row.get::<i32, _>("epoch") as u32);

        let Some(locked) =
            Self::lock_transition_tx(&mut tx, row.stream_id, row.epoch, row.kind).await?
        else {
            tx.commit().await.context(DatabaseSnafu {
                message: "mark_ready_if_current commit",
            })?;
            return Ok(false);
        };

        if current_epoch != row.epoch {
            if locked.activation == ActivationState::Pending
                && locked.activation_version == row.activation_version
            {
                let _ = Self::apply_activation_cas_tx(
                    &mut tx,
                    &locked,
                    &ActivationCas {
                        to: ActivationState::Superseded,
                        owner: Some(None),
                        last_error: None,
                        register_attempt_inc: 0,
                        reason: "epoch_advanced",
                        actor: "mark_ready_if_current",
                    },
                )
                .await?;
            }
            tx.commit().await.context(DatabaseSnafu {
                message: "mark_ready_if_current commit",
            })?;
            return Ok(false);
        }

        if locked.activation == ActivationState::Ready {
            tx.commit().await.context(DatabaseSnafu {
                message: "mark_ready_if_current commit",
            })?;
            return Ok(true);
        }
        if locked.activation_version != row.activation_version
            || locked.activation != ActivationState::Pending
        {
            tx.commit().await.context(DatabaseSnafu {
                message: "mark_ready_if_current commit",
            })?;
            return Ok(false);
        }
        let ok = Self::apply_activation_cas_tx(
            &mut tx,
            &locked,
            &ActivationCas {
                to: ActivationState::Ready,
                owner: Some(None),
                last_error: Some(None),
                register_attempt_inc: 1,
                reason: "register_acked",
                actor: "mark_ready_if_current",
            },
        )
        .await?;
        tx.commit().await.context(DatabaseSnafu {
            message: "mark_ready_if_current commit",
        })?;
        Ok(ok)
    }

    /// Mark a transition's Phase 2 `Committed` (version-CAS). Returns `false`
    /// on miss.
    pub async fn complete_phase2(&self, row: &EpochTransitionRow) -> Result<bool, StorageError> {
        let mut conn = self.pool.acquire().await.context(DatabaseSnafu {
            message: "complete_phase2 acquire",
        })?;
        let mut tx = conn.begin().await.context(DatabaseSnafu {
            message: "complete_phase2 begin",
        })?;
        let Some(locked) =
            Self::lock_transition_tx(&mut tx, row.stream_id, row.epoch, row.kind).await?
        else {
            tx.commit().await.context(DatabaseSnafu {
                message: "complete_phase2 commit",
            })?;
            return Ok(false);
        };
        if locked.phase2_version != row.phase2_version || locked.phase2 != Phase2State::Pending {
            tx.commit().await.context(DatabaseSnafu {
                message: "complete_phase2 commit",
            })?;
            return Ok(false);
        }
        let ok = Self::apply_phase2_cas_tx(
            &mut tx,
            &locked,
            Phase2State::Committed,
            None,
            1,
            "delivered",
            "complete_phase2",
        )
        .await?;
        tx.commit().await.context(DatabaseSnafu {
            message: "complete_phase2 commit",
        })?;
        Ok(ok)
    }

    /// Record a failed Phase 2 delivery attempt (stays `Pending`, bumps
    /// `phase2_attempts` + version, stores the error).
    pub async fn note_phase2_failure(
        &self,
        row: &EpochTransitionRow,
        error: &str,
    ) -> Result<bool, StorageError> {
        let mut conn = self.pool.acquire().await.context(DatabaseSnafu {
            message: "note_phase2_failure acquire",
        })?;
        let mut tx = conn.begin().await.context(DatabaseSnafu {
            message: "note_phase2_failure begin",
        })?;
        let Some(locked) =
            Self::lock_transition_tx(&mut tx, row.stream_id, row.epoch, row.kind).await?
        else {
            tx.commit().await.context(DatabaseSnafu {
                message: "note_phase2_failure commit",
            })?;
            return Ok(false);
        };
        if locked.phase2_version != row.phase2_version || locked.phase2 != Phase2State::Pending {
            tx.commit().await.context(DatabaseSnafu {
                message: "note_phase2_failure commit",
            })?;
            return Ok(false);
        }
        let ok = Self::apply_phase2_cas_tx(
            &mut tx,
            &locked,
            Phase2State::Pending,
            Some(Some(error.to_string())),
            1,
            "attempt_failed",
            "note_phase2_failure",
        )
        .await?;
        tx.commit().await.context(DatabaseSnafu {
            message: "note_phase2_failure commit",
        })?;
        Ok(ok)
    }

    /// All transitions for `stream_id` up to `max_epoch` whose Phase 2 axis is
    /// still `Pending` (oldest epoch first). Used when a successor epoch
    /// publishes `Ready` to promptly flush any pending Phase 2 owned by
    /// superseded predecessors or an earlier `SealOnly` row.
    pub async fn list_pending_phase2_up_to_epoch(
        &self,
        stream_id: StreamId,
        max_epoch: Epoch,
    ) -> Result<Vec<EpochTransitionRow>, StorageError> {
        let rows = sqlx::query(
            "SELECT id, stream_id, epoch, kind, prev_extent_id, prev_start_offset, \
                    prev_end_offset, new_extent_id, activation_state, phase2_state, \
                    register_attempts, phase2_attempts, last_error, owner, version, \
                    activation_version, phase2_version, \
                    TIMESTAMPDIFF(SECOND, updated_at, NOW(3)) AS updated_age_secs, \
                    TIMESTAMPDIFF(MICROSECOND, updated_at, NOW(3)) DIV 1000 AS updated_age_ms, \
                    TIMESTAMPDIFF(MICROSECOND, created_at, NOW(3)) DIV 1000 AS created_age_ms, \
                    TIMESTAMPDIFF(MICROSECOND, lease_updated_at, NOW(3)) DIV 1000 AS lease_age_ms \
             FROM epoch_transition \
             WHERE stream_id = ? AND epoch <= ? AND phase2_state = 1 \
             ORDER BY epoch ASC, kind ASC",
        )
        .bind(stream_id.0)
        .bind(max_epoch.0 as i32)
        .fetch_all(&self.pool)
        .await
        .context(DatabaseSnafu {
            message: "list pending phase2 transitions up to epoch",
        })?;
        let mut out = Vec::with_capacity(rows.len());
        for r in &rows {
            out.push(map_transition_row(r)?);
        }
        Ok(out)
    }

    /// The transition row currently owning Phase 2 delivery for
    /// `(stream_id, prev_extent_id)`, if any.
    pub async fn get_pending_phase2_for_extent(
        &self,
        stream_id: StreamId,
        prev_extent_id: ExtentId,
    ) -> Result<Option<EpochTransitionRow>, StorageError> {
        let row = sqlx::query(
            "SELECT id, stream_id, epoch, kind, prev_extent_id, prev_start_offset, \
                    prev_end_offset, new_extent_id, activation_state, phase2_state, \
                    register_attempts, phase2_attempts, last_error, owner, version, \
                    activation_version, phase2_version, \
                    TIMESTAMPDIFF(SECOND, updated_at, NOW(3)) AS updated_age_secs, \
                    TIMESTAMPDIFF(MICROSECOND, updated_at, NOW(3)) DIV 1000 AS updated_age_ms, \
                    TIMESTAMPDIFF(MICROSECOND, created_at, NOW(3)) DIV 1000 AS created_age_ms, \
                    TIMESTAMPDIFF(MICROSECOND, lease_updated_at, NOW(3)) DIV 1000 AS lease_age_ms \
             FROM epoch_transition \
             WHERE stream_id = ? AND prev_extent_id = ? AND phase2_state = 1 \
             ORDER BY epoch DESC LIMIT 1",
        )
        .bind(stream_id.0)
        .bind(prev_extent_id.0 as i64)
        .fetch_optional(&self.pool)
        .await
        .context(DatabaseSnafu {
            message: "get pending phase2 transition for extent",
        })?;
        row.as_ref().map(map_transition_row).transpose()
    }

    /// Complete Phase 2 for `(stream_id, prev_extent_id)` by identity (used by
    /// the Phase 2 delivery paths which are keyed by sealed extent).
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

    /// Return sealed extents whose Phase 2 delivery is still `Pending`
    /// (replaces the former `extent.commit_pending = 1` scan).
    pub async fn get_commit_pending_extents(&self) -> Result<Vec<StaleExtentRow>, StorageError> {
        let rows = sqlx::query(
            "SELECT stream_id, prev_extent_id AS extent_id, \
                    CASE WHEN kind = 1 THEN epoch ELSE epoch - 1 END AS epoch, \
                    prev_start_offset AS start_offset, prev_end_offset AS end_offset \
             FROM epoch_transition \
             WHERE phase2_state = 1 AND prev_extent_id IS NOT NULL \
             ORDER BY stream_id, prev_extent_id",
        )
        .fetch_all(&self.pool)
        .await
        .context(DatabaseSnafu {
            message: "get_commit_pending_extents",
        })?;

        Ok(rows
            .iter()
            .map(|r| StaleExtentRow {
                stream_id: StreamId(r.get::<u32, _>("stream_id")),
                extent_id: ExtentId(r.get::<i64, _>("extent_id") as u32),
                epoch: Epoch((r.get::<i32, _>("epoch")).max(0) as u32),
                start_offset: r
                    .try_get::<Option<u64>, _>("start_offset")
                    .ok()
                    .flatten()
                    .unwrap_or(0),
                end_offset: r
                    .try_get::<Option<u64>, _>("end_offset")
                    .ok()
                    .flatten()
                    .unwrap_or(0),
            })
            .collect())
    }
}

#[cfg(test)]
mod tests {
    use crate::metadata::types::{
        ActivationState, Phase2State, TransitionAxis, can_transition, can_transition_activation,
        can_transition_phase2,
    };

    #[test]
    fn activation_table_allows_only_lifecycle_edges() {
        use ActivationState::*;
        assert_eq!(
            [
                NotApplicable.as_u8(),
                Pending.as_u8(),
                Ready.as_u8(),
                Superseded.as_u8(),
            ],
            [0, 1, 2, 3]
        );
        let legal = [(Pending, Ready), (Pending, Superseded), (Pending, Pending)];
        for from in [NotApplicable, Pending, Ready, Superseded] {
            for to in [NotApplicable, Pending, Ready, Superseded] {
                assert_eq!(
                    can_transition_activation(from, to),
                    legal.contains(&(from, to)),
                    "{from:?} -> {to:?}"
                );
            }
        }
    }

    #[test]
    fn phase2_table_allows_only_pending_to_committed() {
        use Phase2State::*;
        for (from, to) in [
            (NotApplicable, Pending),
            (NotApplicable, Committed),
            (Pending, NotApplicable),
            (Pending, Pending),
            (Pending, Committed),
            (Committed, Pending),
            (Committed, NotApplicable),
            (Committed, Committed),
        ] {
            assert_eq!(
                can_transition_phase2(from, to),
                (from, to) == (Pending, Committed),
                "{from:?} -> {to:?}"
            );
        }
    }

    #[test]
    fn truncate_bounds_free_form_text_to_column_width() {
        use super::truncate_to_chars;
        assert_eq!(truncate_to_chars("short", 512), "short");
        let long = "x".repeat(5000);
        let bounded = truncate_to_chars(&long, 1024);
        assert_eq!(bounded.chars().count(), 1024);
        // Multibyte characters are cut on a char boundary, never mid-codepoint.
        let wide = "é".repeat(2000);
        assert_eq!(truncate_to_chars(&wide, 10).chars().count(), 10);
    }

    #[test]
    fn raw_dispatch_rejects_unknown_values() {
        assert!(can_transition(
            TransitionAxis::Activation,
            ActivationState::Pending.as_u8(),
            ActivationState::Ready.as_u8()
        ));
        assert!(!can_transition(TransitionAxis::Activation, 99, 1));
        assert!(!can_transition(TransitionAxis::Phase2, 1, 99));
        assert!(!can_transition(TransitionAxis::Phase2, 99, 99));
    }
}
