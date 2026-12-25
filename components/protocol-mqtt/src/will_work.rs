//! Durable SQL discovery & wake-up queues for MQTT Wills and dead-generation purges.
//!
//! Authoritative cancel-vs-release decisions live in `broker-kv` (`NS_SESSION`, `b"w" || will_id`),
//! while immutable Will bodies and dispatch progress live in `NS_WILL = 3`. SQL rows here are
//! monotonically revision-fenced projections (`kv_revision`) that drive bounded indexed sweeps.

use broker_core::errors::{BrokerError, DatabaseSnafu, InternalSnafu};
use broker_kv::{Condition, Error as KvError, Mutation};
use snafu::ResultExt;
use sqlx::mysql::MySqlRow;
use sqlx::{MySqlConnection, Row};
use uuid::Uuid;

use crate::session_store::{WillDecision, will_decision_key};
use crate::store::{MAX_CLIENT_ID_BYTES, MqttStateStore};

pub(crate) const STAGING_TIMEOUT_MS: u64 = 30_000;
/// Hold `WillDecision::Aborted` tombstones in KV for 60 s past abort so a stalled
/// `CONNECT` (bounded by 25 s local staging deadline) can never activate after removal.
pub(crate) const ABORTED_TOMBSTONE_GRACE_MS: u64 = 60_000;

#[derive(Clone, Copy, Debug, Eq, PartialEq, Ord, PartialOrd)]
#[repr(u8)]
pub enum WorkState {
    Staging = 0,
    Armed = 1,
    Waiting = 2,
    Ready = 3,
    Cleanup = 4,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct WillWork {
    pub will_id: Uuid,
    pub client_id: String,
    pub session_epoch: Option<u64>,
    pub state: WorkState,
    pub delay_secs: u32,
    pub created_at_ms: u64,
    pub closed_at_ms: Option<u64>,
    pub due_at_ms: Option<u64>,
    pub next_wake_ms: Option<u64>,
    pub retry_count: u32,
    pub work_version: u64,
    pub kv_revision: u64,
    pub owner_broker_id: Option<i32>,
    pub owner_incarnation_id: Option<u64>,
}

/// The continuation refers to the last SQL index entry, not the last valid
/// job. A full page may contain no dispatchable jobs at all.
#[derive(Debug)]
pub struct WillWorkPage {
    pub rows: Vec<WillWork>,
    pub next: Option<(u64, Uuid)>,
}

/// Queued dead session generation awaiting bounded multi-batch KV child deletion.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct PurgeWork {
    pub client_id: String,
    pub generation: Uuid,
    pub created_at_ms: u64,
    pub next_wake_ms: u64,
    pub retry_count: u32,
}

impl WillWork {
    fn index_id(row: &MySqlRow) -> Result<Uuid, BrokerError> {
        let raw: &[u8] = row.try_get("will_id").context(DatabaseSnafu {
            message: "read MQTT Will index key",
        })?;
        Uuid::from_slice(raw).map_err(|_| {
            InternalSnafu {
                message: "invalid MQTT Will index key width",
            }
            .build()
        })
    }

    pub fn decode(row: &MySqlRow) -> Result<Self, BrokerError> {
        let invalid = || {
            InternalSnafu {
                message: "invalid MQTT Will work row",
            }
            .build()
        };
        let client: &[u8] = row.try_get("client_id").map_err(|_| invalid())?;
        let state = match row.try_get::<u8, _>("state").map_err(|_| invalid())? {
            0 => WorkState::Staging,
            1 => WorkState::Armed,
            2 => WorkState::Waiting,
            3 => WorkState::Ready,
            4 => WorkState::Cleanup,
            _ => return Err(invalid()),
        };
        let work = Self {
            will_id: Self::index_id(row)?,
            client_id: std::str::from_utf8(client)
                .map_err(|_| invalid())?
                .to_owned(),
            session_epoch: row.try_get("session_epoch").map_err(|_| invalid())?,
            state,
            delay_secs: row.try_get("delay_secs").map_err(|_| invalid())?,
            created_at_ms: row.try_get("created_at_ms").map_err(|_| invalid())?,
            closed_at_ms: row.try_get("closed_at_ms").map_err(|_| invalid())?,
            due_at_ms: row.try_get("due_at_ms").map_err(|_| invalid())?,
            next_wake_ms: row.try_get("next_wake_ms").map_err(|_| invalid())?,
            retry_count: row.try_get("retry_count").map_err(|_| invalid())?,
            work_version: row.try_get("work_version").map_err(|_| invalid())?,
            kv_revision: row.try_get("kv_revision").map_err(|_| invalid())?,
            owner_broker_id: row.try_get("owner_broker_id").map_err(|_| invalid())?,
            owner_incarnation_id: row.try_get("owner_incarnation_id").map_err(|_| invalid())?,
        };
        if work.will_id.is_nil()
            || work.client_id.is_empty()
            || work.work_version == 0
            || (work.next_wake_ms.is_none() != (state == WorkState::Armed))
            || (state == WorkState::Staging && work.session_epoch.is_some())
            || (matches!(
                state,
                WorkState::Armed | WorkState::Waiting | WorkState::Ready
            ) && work.session_epoch.is_none())
            || (matches!(state, WorkState::Waiting | WorkState::Ready)
                && (work.closed_at_ms.is_none() || work.due_at_ms.is_none()))
        {
            return Err(invalid());
        }
        Ok(work)
    }
}

/// Authoritative database wall clock (Unix ms).
pub async fn db_now_ms(conn: &mut MySqlConnection) -> Result<u64, BrokerError> {
    sqlx::query_scalar("SELECT CAST(UNIX_TIMESTAMP(CURRENT_TIMESTAMP(3)) * 1000 AS UNSIGNED)")
        .fetch_one(conn)
        .await
        .context(DatabaseSnafu {
            message: "read database time for MQTT Will",
        })
}

impl MqttStateStore {
    pub async fn will_now_ms(&self) -> Result<u64, BrokerError> {
        let mut conn = self.pool().acquire().await.context(DatabaseSnafu {
            message: "acquire MQTT Will clock connection",
        })?;
        db_now_ms(&mut conn).await
    }

    /// Commit before submitting the `NS_WILL` staging batch. Records reserving broker identity
    /// (`owner_broker_id`, `owner_incarnation_id`) when connected so dead-owner recovery can
    /// immediately find crashed-after-KV-commit `Staging` rows without waiting 30 s.
    pub async fn reserve_will(
        &self,
        client_id: &str,
        will_id: Uuid,
        delay_secs: u32,
    ) -> Result<(), BrokerError> {
        if will_id.is_nil() || client_id.is_empty() || client_id.len() > MAX_CLIENT_ID_BYTES {
            return InternalSnafu {
                message: "invalid MQTT Will reservation",
            }
            .fail();
        }
        let now = self.will_now_ms().await?;
        let owner_broker_id = self.socket.map(|s| s.broker_id);
        let owner_incarnation_id = self.socket.map(|s| s.incarnation_id);
        sqlx::query(
            "INSERT INTO broker_mqtt_will_work \
             (will_id, client_id, state, delay_secs, created_at_ms, next_wake_ms, \
              kv_revision, owner_broker_id, owner_incarnation_id) \
             VALUES (?, ?, ?, ?, ?, ?, 0, ?, ?)",
        )
        .bind(will_id.as_bytes().as_slice())
        .bind(client_id.as_bytes())
        .bind(WorkState::Staging as u8)
        .bind(delay_secs)
        .bind(now)
        .bind(now.saturating_add(STAGING_TIMEOUT_MS))
        .bind(owner_broker_id)
        .bind(owner_incarnation_id)
        .execute(self.pool())
        .await
        .context(DatabaseSnafu {
            message: "reserve MQTT Will",
        })?;
        Ok(())
    }

    /// Monotonically project an authoritative KV `WillDecision` (`NS_SESSION`, `b"w" || will_id`)
    /// forward into SQL `broker_mqtt_will_work`. Out-of-order delayed SQL syncs with a lower
    /// `kv_revision` or backward state transition are ignored cleanly.
    pub(crate) async fn sync_will_work_from_decision(
        &self,
        client_id: &str,
        will_id: Uuid,
        decision: WillDecision,
        kv_revision: u64,
        now_ms: u64,
    ) -> Result<(), BrokerError> {
        let (state, session_epoch, delay_secs, closed_at_ms, due_at_ms, next_wake_ms) =
            match decision {
                WillDecision::Armed {
                    session_epoch,
                    delay_secs,
                    ..
                } => (
                    WorkState::Armed,
                    Some(session_epoch),
                    delay_secs,
                    None,
                    None,
                    None,
                ),
                WillDecision::Waiting {
                    session_epoch,
                    delay_secs,
                    closed_at_ms,
                    due_at_ms,
                    ..
                } => (
                    WorkState::Waiting,
                    Some(session_epoch),
                    delay_secs,
                    Some(closed_at_ms),
                    Some(due_at_ms),
                    Some(due_at_ms),
                ),
                WillDecision::Ready {
                    session_epoch,
                    closed_at_ms,
                    due_at_ms,
                    ..
                } => (
                    WorkState::Ready,
                    Some(session_epoch),
                    0u32,
                    Some(closed_at_ms),
                    Some(due_at_ms),
                    Some(now_ms),
                ),
                WillDecision::Cancelled { session_epoch, .. } => (
                    WorkState::Cleanup,
                    Some(session_epoch),
                    0u32,
                    None,
                    None,
                    Some(now_ms),
                ),
                WillDecision::Aborted { .. } => {
                    (WorkState::Cleanup, None, 0u32, None, None, Some(now_ms))
                }
            };

        // Insert if missing (e.g. crash/audit repair) or advance strictly monotonically
        // by `(kv_revision, state)` so stale projections can never revert newer KV state.
        sqlx::query(
            "INSERT INTO broker_mqtt_will_work \
             (will_id, client_id, session_epoch, state, delay_secs, created_at_ms, \
              closed_at_ms, due_at_ms, next_wake_ms, retry_count, work_version, kv_revision) \
             VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, 0, 1, ?) \
             ON DUPLICATE KEY UPDATE \
             session_epoch = IF(VALUES(kv_revision) >= kv_revision AND VALUES(state) > state, \
                                COALESCE(VALUES(session_epoch), session_epoch), session_epoch), \
             delay_secs    = IF(VALUES(kv_revision) >= kv_revision AND VALUES(state) > state AND VALUES(delay_secs) > 0, \
                                VALUES(delay_secs), delay_secs), \
             closed_at_ms  = IF(VALUES(kv_revision) >= kv_revision AND VALUES(state) > state, \
                                COALESCE(VALUES(closed_at_ms), closed_at_ms), closed_at_ms), \
             due_at_ms     = IF(VALUES(kv_revision) >= kv_revision AND VALUES(state) > state, \
                                COALESCE(VALUES(due_at_ms), due_at_ms), due_at_ms), \
             next_wake_ms  = IF(VALUES(kv_revision) >= kv_revision AND VALUES(state) > state, \
                                VALUES(next_wake_ms), next_wake_ms), \
             retry_count   = IF(VALUES(kv_revision) >= kv_revision AND VALUES(state) > state, \
                                0, retry_count), \
             work_version  = IF(VALUES(kv_revision) >= kv_revision AND VALUES(state) > state, \
                                work_version + 1, work_version), \
             state         = IF(VALUES(kv_revision) >= kv_revision AND VALUES(state) > state, \
                                VALUES(state), state), \
             kv_revision   = GREATEST(kv_revision, VALUES(kv_revision))",
        )
        .bind(will_id.as_bytes().as_slice())
        .bind(client_id.as_bytes())
        .bind(session_epoch)
        .bind(state as u8)
        .bind(delay_secs)
        .bind(now_ms)
        .bind(closed_at_ms)
        .bind(due_at_ms)
        .bind(next_wake_ms)
        .bind(kv_revision)
        .execute(self.pool())
        .await
        .context(DatabaseSnafu {
            message: "sync MQTT Will work from KV decision",
        })?;
        Ok(())
    }

    pub async fn load_will_work(&self, will_id: Uuid) -> Result<Option<WillWork>, BrokerError> {
        sqlx::query("SELECT * FROM broker_mqtt_will_work WHERE will_id = ?")
            .bind(will_id.as_bytes().as_slice())
            .fetch_optional(self.pool())
            .await
            .context(DatabaseSnafu {
                message: "load MQTT Will work",
            })?
            .as_ref()
            .map(WillWork::decode)
            .transpose()
    }

    /// Discovery only. A wake-up never authorizes publication or deletion.
    pub async fn list_will_work(
        &self,
        state: WorkState,
        now_ms: u64,
        after: Option<(u64, Uuid)>,
        limit: u32,
    ) -> Result<WillWorkPage, BrokerError> {
        let wake = after.map_or(0, |(wake, _)| wake);
        let id = after
            .as_ref()
            .map_or(&[][..], |(_, id)| id.as_bytes().as_slice());
        let rows = sqlx::query(
            "SELECT * FROM broker_mqtt_will_work WHERE state = ? AND next_wake_ms <= ? \
             AND (next_wake_ms > ? OR (next_wake_ms = ? AND will_id > ?)) \
             ORDER BY next_wake_ms, will_id LIMIT ?",
        )
        .bind(state as u8)
        .bind(now_ms)
        .bind(wake)
        .bind(wake)
        .bind(id)
        .bind(limit)
        .fetch_all(self.pool())
        .await
        .context(DatabaseSnafu {
            message: "list due MQTT Will work",
        })?;
        let next = if let Some(last) = rows.last().filter(|_| rows.len() == limit as usize) {
            let wake = last.try_get("next_wake_ms").context(DatabaseSnafu {
                message: "read MQTT Will index wake",
            })?;
            Some((wake, WillWork::index_id(last)?))
        } else {
            None
        };
        let mut valid = Vec::with_capacity(rows.len());
        for row in &rows {
            match WillWork::decode(row) {
                Ok(work) => valid.push(work),
                Err(error) => {
                    let id = WillWork::index_id(row)?;
                    log::error!("skipping malformed MQTT Will {id} in {state:?}: {error}")
                }
            }
        }
        Ok(WillWorkPage { rows: valid, next })
    }

    /// List `Staging` Will reservations recorded by a specific `(broker_id, incarnation_id)` so
    /// dead-owner sweeps catch crashed-after-KV-commit sessions immediately without waiting 30 s.
    pub async fn list_staging_wills_by_owner(
        &self,
        broker_id: i32,
        incarnation_id: u64,
        after: Option<Uuid>,
        limit: u32,
    ) -> Result<Vec<WillWork>, BrokerError> {
        let after_bytes = after
            .as_ref()
            .map_or(&[][..], |id| id.as_bytes().as_slice());
        let rows = sqlx::query(
            "SELECT * FROM broker_mqtt_will_work \
             WHERE state = ? AND owner_broker_id = ? AND owner_incarnation_id = ? \
               AND will_id > ? \
             ORDER BY will_id LIMIT ?",
        )
        .bind(WorkState::Staging as u8)
        .bind(broker_id)
        .bind(incarnation_id)
        .bind(after_bytes)
        .bind(limit)
        .fetch_all(self.pool())
        .await
        .context(DatabaseSnafu {
            message: "list Staging MQTT Wills by owner",
        })?;
        let mut out = Vec::with_capacity(rows.len());
        for row in &rows {
            if let Ok(work) = WillWork::decode(row) {
                out.push(work);
            }
        }
        Ok(out)
    }

    /// Fence a `Staging` reservation in KV (`WillDecision::Aborted` with `Condition::Absent`)
    /// before moving SQL to `Cleanup`. If CONNECT already activated `will_id` in KV, reconcile
    /// SQL forward from the authoritative KV decision instead of aborting!
    pub async fn fence_and_abort_will(
        &self,
        client_id: &str,
        will_id: Uuid,
        now_ms: u64,
    ) -> Result<bool, BrokerError> {
        let sessions = self.session_store();
        if sessions.is_enabled() {
            let w_key = will_decision_key(sessions.table(), client_id, will_id);
            let aborted = WillDecision::Aborted {
                aborted_at_ms: now_ms,
            };
            let ops = [Mutation::put(w_key, aborted.encode(will_id)?).when(Condition::Absent)];
            match sessions
                .write_with_idempotent_retry(Uuid::new_v4(), &ops)
                .await
            {
                Ok(abort_rev) => {
                    self.sync_will_work_from_decision(
                        client_id, will_id, aborted, abort_rev, now_ms,
                    )
                    .await?;
                    return Ok(true);
                }
                Err(KvError::Conflict { .. }) => {
                    // CONNECT already wrote a WillDecision (or another reaper wrote Aborted).
                    if let Some((decision, rev)) =
                        sessions.get_will_decision(client_id, will_id).await?
                    {
                        self.sync_will_work_from_decision(
                            client_id, will_id, decision, rev, now_ms,
                        )
                        .await?;
                        return Ok(matches!(decision, WillDecision::Aborted { .. }));
                    }
                    return Ok(false);
                }
                Err(e) => return Err(e.into()),
            }
        }
        self.abort_will_sql(will_id, now_ms).await
    }

    async fn abort_will_sql(&self, will_id: Uuid, now: u64) -> Result<bool, BrokerError> {
        let result = sqlx::query(
            "UPDATE broker_mqtt_will_work SET state = ?, next_wake_ms = ?, \
             work_version = work_version + 1 WHERE will_id = ? AND state = ?",
        )
        .bind(WorkState::Cleanup as u8)
        .bind(now)
        .bind(will_id.as_bytes().as_slice())
        .bind(WorkState::Staging as u8)
        .execute(self.pool())
        .await
        .context(DatabaseSnafu {
            message: "abort staged MQTT Will",
        })?;
        Ok(result.rows_affected() == 1)
    }

    /// Only the creator can abort an unactivated reservation. Never undo a
    /// concurrent activation, including one whose commit reply was lost.
    pub async fn abort_will(&self, will_id: Uuid) -> Result<bool, BrokerError> {
        let now = self.will_now_ms().await?;
        if let Some(work) = self.load_will_work(will_id).await? {
            if work.state != WorkState::Staging {
                return Ok(false);
            }
            if self.session_store().is_enabled() {
                return self
                    .fence_and_abort_will(&work.client_id, will_id, now)
                    .await;
            }
        }
        self.abort_will_sql(will_id, now).await
    }

    /// Reap an expired `Staging` reservation by fencing `WillDecision::Aborted` in KV first!
    /// Returns `Ok(true)` iff the reservation was aborted and moved to `Cleanup`.
    pub async fn reap_will(&self, work: &WillWork, now_ms: u64) -> Result<bool, BrokerError> {
        if work.state != WorkState::Staging || work.next_wake_ms.is_none_or(|wake| wake > now_ms) {
            return Ok(false);
        }
        if self.session_store().is_enabled() {
            return self
                .fence_and_abort_will(&work.client_id, work.will_id, now_ms)
                .await;
        }
        self.queue_will_cleanup(work, now_ms).await
    }

    /// Call only after observing a durable Done checkpoint in `NS_WILL`.
    pub async fn finish_will(&self, work: &WillWork) -> Result<bool, BrokerError> {
        if work.state != WorkState::Ready {
            return Ok(false);
        }
        self.queue_will_cleanup(work, self.will_now_ms().await?)
            .await
    }

    async fn queue_will_cleanup(&self, work: &WillWork, now_ms: u64) -> Result<bool, BrokerError> {
        let result = sqlx::query(
            "UPDATE broker_mqtt_will_work SET state = ?, next_wake_ms = ?, retry_count = 0, \
             work_version = work_version + 1 WHERE will_id = ? AND state = ? AND work_version = ? \
             AND (state <> ? OR next_wake_ms <= ?)",
        )
        .bind(WorkState::Cleanup as u8)
        .bind(now_ms)
        .bind(work.will_id.as_bytes().as_slice())
        .bind(work.state as u8)
        .bind(work.work_version)
        .bind(WorkState::Staging as u8)
        .bind(now_ms)
        .execute(self.pool())
        .await
        .context(DatabaseSnafu {
            message: "queue MQTT Will cleanup",
        })?;
        Ok(result.rows_affected() == 1)
    }

    /// Back off a failed attempt without changing the original MQTT deadline.
    pub async fn retry_will(
        &self,
        work: &WillWork,
        next_wake_ms: u64,
    ) -> Result<bool, BrokerError> {
        if !matches!(work.state, WorkState::Ready | WorkState::Cleanup) {
            return Ok(false);
        }
        let result = sqlx::query(
            "UPDATE broker_mqtt_will_work SET next_wake_ms = ?, retry_count = ?, \
             work_version = work_version + 1 WHERE will_id = ? AND state = ? AND work_version = ?",
        )
        .bind(next_wake_ms)
        .bind(work.retry_count.saturating_add(1))
        .bind(work.will_id.as_bytes().as_slice())
        .bind(work.state as u8)
        .bind(work.work_version)
        .execute(self.pool())
        .await
        .context(DatabaseSnafu {
            message: "reschedule MQTT Will work",
        })?;
        Ok(result.rows_affected() == 1)
    }

    /// Remove only after both `NS_WILL` rows and terminal `NS_SESSION` `WillDecision` are gone.
    pub async fn remove_will_work(&self, work: &WillWork) -> Result<bool, BrokerError> {
        if work.state != WorkState::Cleanup {
            return Ok(false);
        }
        let result = sqlx::query(
            "DELETE FROM broker_mqtt_will_work WHERE will_id = ? AND state = ? AND work_version = ?",
        )
        .bind(work.will_id.as_bytes().as_slice())
        .bind(WorkState::Cleanup as u8)
        .bind(work.work_version)
        .execute(self.pool())
        .await
        .context(DatabaseSnafu {
            message: "remove cleaned MQTT Will",
        })?;
        Ok(result.rows_affected() == 1)
    }

    // -------------------------------------------------------------------------
    // Generation purge queue (`broker_mqtt_purge_work`)
    // -------------------------------------------------------------------------

    pub async fn enqueue_purge_work(
        &self,
        client_id: &str,
        generation: Uuid,
        created_at_ms: u64,
        next_wake_ms: u64,
    ) -> Result<(), BrokerError> {
        if generation.is_nil() || client_id.is_empty() {
            return Ok(());
        }
        sqlx::query(
            "INSERT IGNORE INTO broker_mqtt_purge_work \
             (client_id, generation, created_at_ms, next_wake_ms, retry_count) \
             VALUES (?, ?, ?, ?, 0)",
        )
        .bind(client_id.as_bytes())
        .bind(generation.as_bytes().as_slice())
        .bind(created_at_ms)
        .bind(next_wake_ms)
        .execute(self.pool())
        .await
        .context(DatabaseSnafu {
            message: "enqueue MQTT generation purge work",
        })?;
        Ok(())
    }

    pub async fn list_due_purge_work(
        &self,
        cutoff_ms: u64,
        after: Option<(u64, &str, Uuid)>,
        limit: u32,
    ) -> Result<Vec<PurgeWork>, BrokerError> {
        let (wake, cid, gen_bytes): (u64, &[u8], &[u8]) = match &after {
            Some((w, c, g)) => (*w, c.as_bytes(), g.as_bytes().as_slice()),
            None => (0, &[], &[]),
        };
        let rows = sqlx::query(
            "SELECT client_id, generation, created_at_ms, next_wake_ms, retry_count \
             FROM broker_mqtt_purge_work \
             WHERE next_wake_ms <= ? \
               AND (next_wake_ms > ? \
                    OR (next_wake_ms = ? AND (client_id > ? OR (client_id = ? AND generation > ?)))) \
             ORDER BY next_wake_ms, client_id, generation LIMIT ?",
        )
        .bind(cutoff_ms)
        .bind(wake)
        .bind(wake)
        .bind(cid)
        .bind(cid)
        .bind(gen_bytes)
        .bind(limit)
        .fetch_all(self.pool())
        .await
        .context(DatabaseSnafu {
            message: "list due MQTT purge work",
        })?;
        let mut out = Vec::with_capacity(rows.len());
        for row in rows {
            let raw_cid: Vec<u8> = row.try_get("client_id").context(DatabaseSnafu {
                message: "decode purge client_id",
            })?;
            let raw_gen: Vec<u8> = row.try_get("generation").context(DatabaseSnafu {
                message: "decode purge generation",
            })?;
            let Ok(client_id) = String::from_utf8(raw_cid) else {
                continue;
            };
            let Ok(generation) = Uuid::from_slice(&raw_gen) else {
                continue;
            };
            out.push(PurgeWork {
                client_id,
                generation,
                created_at_ms: row.try_get("created_at_ms").context(DatabaseSnafu {
                    message: "decode purge created_at_ms",
                })?,
                next_wake_ms: row.try_get("next_wake_ms").context(DatabaseSnafu {
                    message: "decode purge next_wake_ms",
                })?,
                retry_count: row.try_get("retry_count").context(DatabaseSnafu {
                    message: "decode purge retry_count",
                })?,
            });
        }
        Ok(out)
    }

    pub async fn retry_purge_work(
        &self,
        client_id: &str,
        generation: Uuid,
        next_wake_ms: u64,
    ) -> Result<(), BrokerError> {
        sqlx::query(
            "UPDATE broker_mqtt_purge_work \
             SET next_wake_ms = ?, retry_count = retry_count + 1 \
             WHERE client_id = ? AND generation = ?",
        )
        .bind(next_wake_ms)
        .bind(client_id.as_bytes())
        .bind(generation.as_bytes().as_slice())
        .execute(self.pool())
        .await
        .context(DatabaseSnafu {
            message: "reschedule MQTT purge work",
        })?;
        Ok(())
    }

    pub async fn remove_purge_work(
        &self,
        client_id: &str,
        generation: Uuid,
    ) -> Result<(), BrokerError> {
        sqlx::query("DELETE FROM broker_mqtt_purge_work WHERE client_id = ? AND generation = ?")
            .bind(client_id.as_bytes())
            .bind(generation.as_bytes().as_slice())
            .execute(self.pool())
            .await
            .context(DatabaseSnafu {
                message: "remove MQTT purge work",
            })?;
        Ok(())
    }

    pub async fn count_purge_work(&self) -> Result<u64, BrokerError> {
        sqlx::query_scalar("SELECT CAST(COUNT(*) AS UNSIGNED) FROM broker_mqtt_purge_work")
            .fetch_one(self.pool())
            .await
            .context(DatabaseSnafu {
                message: "count MQTT purge work",
            })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::session_store::SessionStore;
    use broker_core::config::BrokerConfig;
    use broker_core::metadata::BrokerMetadataStore;
    use broker_kv::{PartitionClient, PartitionId, RangePartition, TableId};
    use object_store::memory::InMemory;
    use partition_server::PartitionStore;
    use slatedb_wal::slatedb::{Db, config::Settings};
    use std::sync::Arc;
    use std::time::Duration;

    async fn mem_sessions() -> Arc<SessionStore> {
        let db = Db::builder("will-work-tests", Arc::new(InMemory::new()))
            .with_settings(Settings {
                compactor_options: None,
                garbage_collector_options: None,
                flush_interval: Some(Duration::from_millis(1)),
                ..Default::default()
            })
            .build()
            .await
            .unwrap();
        let ps = Arc::new(
            PartitionStore::from_db(
                db,
                RangePartition {
                    id: PartitionId(1),
                    table: TableId(1),
                    lower: None,
                    upper: None,
                },
            )
            .await
            .unwrap(),
        );
        SessionStore::new(PartitionClient::local(ps), TableId(1))
    }

    #[tokio::test]
    #[ignore = "requires an isolated MYSQL_DATABASE"]
    async fn invalid_jobs_do_not_block_dispatch_on_this_or_the_next_page() {
        let metadata = BrokerMetadataStore::connect(&BrokerConfig::default().mysql_url(), 2)
            .await
            .unwrap();
        metadata.migrate().await.unwrap();
        let store = MqttStateStore::new(&metadata, mem_sessions().await);
        let mut ids = [Uuid::new_v4(), Uuid::new_v4(), Uuid::new_v4()];
        ids.sort();
        for id in ids {
            sqlx::query(
                "INSERT INTO broker_mqtt_will_work \
                 (will_id, client_id, session_epoch, state, delay_secs, created_at_ms, \
                  closed_at_ms, due_at_ms, next_wake_ms) VALUES (?, 'page', 1, ?, 0, 1, 2, ?, 2)",
            )
            .bind(id.as_bytes().as_slice())
            .bind(WorkState::Ready as u8)
            .bind((id == ids[2]).then_some(2_u64))
            .execute(store.pool())
            .await
            .unwrap();
        }
        let first = store
            .list_will_work(WorkState::Ready, 2, None, 2)
            .await
            .unwrap();
        assert!(first.rows.is_empty());
        assert_eq!(first.next, Some((2, ids[1])));
        let second = store
            .list_will_work(WorkState::Ready, 2, first.next, 2)
            .await
            .unwrap();
        assert_eq!(second.rows.len(), 1);
        assert_eq!(second.rows[0].will_id, ids[2]);
        assert_eq!(second.next, None);
        let mixed = store
            .list_will_work(WorkState::Ready, 2, None, 4)
            .await
            .unwrap();
        assert_eq!(mixed.rows, second.rows);
        assert_eq!(mixed.next, None);
        assert!(store.load_will_work(ids[0]).await.is_err());
        for id in ids {
            sqlx::query("DELETE FROM broker_mqtt_will_work WHERE will_id = ?")
                .bind(id.as_bytes().as_slice())
                .execute(store.pool())
                .await
                .unwrap();
        }
    }

    #[tokio::test]
    #[ignore = "requires an isolated MYSQL_DATABASE"]
    async fn staging_timeout_and_cleanup_are_version_fenced() {
        let metadata = BrokerMetadataStore::connect(&BrokerConfig::default().mysql_url(), 2)
            .await
            .unwrap();
        metadata.migrate().await.unwrap();
        let store = MqttStateStore::new(&metadata, mem_sessions().await);
        let id = Uuid::new_v4();
        store.reserve_will("test", id, 17).await.unwrap();
        assert!(store.reserve_will("test", id, 18).await.is_err());
        let work = store.load_will_work(id).await.unwrap().unwrap();
        let wake = work.next_wake_ms.unwrap();
        assert_eq!(work.delay_secs, 17);
        assert_eq!(wake - work.created_at_ms, STAGING_TIMEOUT_MS);
        assert!(!store.retry_will(&work, wake + 1).await.unwrap());
        assert!(!store.reap_will(&work, wake - 1).await.unwrap());
        let due = store
            .list_will_work(WorkState::Staging, wake, None, 256)
            .await
            .unwrap();
        assert!(due.rows.contains(&work));
        let rest = store
            .list_will_work(WorkState::Staging, wake, Some((wake, id)), 256)
            .await
            .unwrap();
        assert!(!rest.rows.contains(&work));
        assert!(store.reap_will(&work, wake).await.unwrap());
        assert!(!store.abort_will(id).await.unwrap());
        assert!(!store.retry_will(&work, wake + 1).await.unwrap());
        let cleanup = store.load_will_work(id).await.unwrap().unwrap();
        assert_eq!(cleanup.state, WorkState::Cleanup);
        assert!(store.retry_will(&cleanup, wake + 1).await.unwrap());
        assert!(!store.remove_will_work(&cleanup).await.unwrap());
        let updated = store.load_will_work(id).await.unwrap().unwrap();
        assert_eq!(updated.retry_count, 1);
        assert!(store.remove_will_work(&updated).await.unwrap());
        assert!(store.load_will_work(id).await.unwrap().is_none());
    }
}
