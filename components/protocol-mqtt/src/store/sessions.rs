//! The session row serializes every decision about an attached Will. Lock it
//! first, then its work rows in UUID order. No KV or router calls in this module.

use std::ops::RangeInclusive;
use std::time::{Duration, Instant};

use broker_core::cluster::{BROKER_STATE_ALIVE, owner_death_ms};
use broker_core::errors::{BrokerError, DatabaseSnafu, InternalSnafu};
use common::types::StreamId;
use snafu::ResultExt;
use sqlx::{MySql, Row, Transaction, mysql::MySqlRow};
use uuid::Uuid;

use super::decisions::{
    CloseDecision, Decision, compute_expires_at, deadline, on_close, on_takeover, resumable,
};
use super::{
    MAX_TXN_RETRIES, MqttStateStore, SessionLease, decode_session_row, is_retryable_lease_error,
    take_failpoint, upsert_cursors,
};
use crate::will_work::{WillWork, WorkState, db_now_ms};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct SocketId {
    pub broker_id: i32,
    pub incarnation_id: u64,
    pub conn_id: u64,
}

impl SessionLease {
    pub(crate) fn socket(&self) -> SocketId {
        SocketId {
            broker_id: self.broker_id,
            incarnation_id: self.incarnation_id,
            conn_id: self.conn_id,
        }
    }

    /// Recovery may still be paging through this broker's sessions. A known
    /// death starts both clocks even when the session itself is still Armed.
    fn apply_owner_death(&mut self, death_ms: u64, now: u64) {
        self.connected = false;
        self.disconnected_at_ms = death_ms.min(now);
        self.expires_at_ms = compute_expires_at(self.disconnected_at_ms, self.expiry_secs);
    }
}

#[derive(Debug, Clone)]
pub struct LeaseAcquireOutcome {
    pub session_epoch: u64,
    pub session_present: bool,
    pub previous_live_owner: Option<SessionLease>,
    pub previous_disconnected_at_ms: u64,
    pub ready_will_id: Option<Uuid>,
    pub(crate) lease: SessionLease,
}

/// A retry keeps both the original close observation and the final cursor batch.
#[derive(Debug, Clone)]
pub struct PendingClose {
    pub client_id: String,
    pub(crate) lease: SessionLease,
    pub(crate) observed: Instant,
    pub(crate) expiry_secs: u32,
    pub(crate) decision: CloseDecision,
    pub(crate) cursors: Vec<(StreamId, u64)>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum DisconnectOutcome {
    Superseded,
    Updated { ready_will_id: Option<Uuid> },
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct OrphanRecoveryOutcome {
    pub ready_will_id: Option<Uuid>,
}

enum Close<'a> {
    Local(&'a PendingClose),
    Orphan,
}

struct EffectiveClose<'a> {
    closed: u64,
    expiry: u32,
    decision: CloseDecision,
    cursors: &'a [(StreamId, u64)],
}

/// The server sampled its clock somewhere between send and receive. Using
/// only receive time would subtract reply latency from the observed close.
struct ClockSample {
    sent: Instant,
    db_ms: u64,
    received: Instant,
}

impl ClockSample {
    fn observation_ms(&self, observed: Instant) -> RangeInclusive<u64> {
        let estimate = |sample: Instant| {
            self.db_ms
                .saturating_sub(sample.saturating_duration_since(observed).as_millis() as u64)
        };
        estimate(self.received)..=estimate(self.sent)
    }
}

impl<'a> Close<'a> {
    fn effective(
        self,
        clock: &ClockSample,
        death: Option<u64>,
        original_expiry: u32,
    ) -> Option<EffectiveClose<'a>> {
        if let Self::Local(c) = self {
            // Only a provably earlier close can override a confirmed death.
            let closed = *clock.observation_ms(c.observed).end();
            if death.is_none_or(|d| closed < d) {
                return Some(EffectiveClose {
                    closed,
                    expiry: c.expiry_secs,
                    decision: c.decision,
                    cursors: &c.cursors,
                });
            }
        }
        // Never apply an expiry override, cancellation or cursor batch from
        // a socket whose authority was already lost at the time of close.
        Some(EffectiveClose {
            closed: death?.min(clock.db_ms),
            expiry: original_expiry,
            decision: CloseDecision::Trigger,
            cursors: &[],
        })
    }
}

/// Only the fields needed for session decisions; the body is never read here.
struct LockedWill {
    id: Uuid,
    version: u64,
    delay_secs: u32,
    closed_at_ms: Option<u64>,
    due_at_ms: Option<u64>,
    next_wake_ms: Option<u64>,
}

async fn lock_session(
    tx: &mut Transaction<'_, MySql>,
    client_id: &str,
) -> Result<Option<SessionLease>, BrokerError> {
    sqlx::query(
        "SELECT session_epoch, broker_id, incarnation_id, conn_id, connected, expiry_secs, \
         disconnected_at_ms, expires_at_ms, active_will_id FROM broker_mqtt_session \
         WHERE client_id = ? FOR UPDATE",
    )
    .bind(client_id.as_bytes())
    .fetch_optional(&mut **tx)
    .await
    .context(DatabaseSnafu {
        message: "lock MQTT session",
    })?
    .as_ref()
    .map(decode_session_row)
    .transpose()
}

async fn lock_broker(
    tx: &mut Transaction<'_, MySql>,
    broker_id: i32,
) -> Result<Option<(u64, u8)>, BrokerError> {
    sqlx::query_as(
        "SELECT incarnation_id, state FROM broker_node WHERE broker_id = ? LOCK IN SHARE MODE",
    )
    .bind(broker_id)
    .fetch_optional(&mut **tx)
    .await
    .context(DatabaseSnafu {
        message: "confirm MQTT broker incarnation",
    })
}

impl LockedWill {
    async fn lock(
        tx: &mut Transaction<'_, MySql>,
        client_id: &str,
        id: Uuid,
        lease: Option<&SessionLease>,
    ) -> Result<Self, BrokerError> {
        let expected_state = match lease {
            None => WorkState::Staging,
            Some(l) if l.connected => WorkState::Armed,
            Some(_) => WorkState::Waiting,
        };
        let (version, delay_secs, closed_at_ms, due_at_ms, next_wake_ms) = sqlx::query_as(
            "SELECT work_version, delay_secs, closed_at_ms, due_at_ms, next_wake_ms \
             FROM broker_mqtt_will_work WHERE will_id = ? AND client_id = ? \
             AND session_epoch <=> ? AND state = ? FOR UPDATE",
        )
        .bind(id.as_bytes().as_slice())
        .bind(client_id.as_bytes())
        .bind(lease.map(|l| l.session_epoch))
        .bind(expected_state as u8)
        .fetch_one(&mut **tx)
        .await
        .context(DatabaseSnafu {
            message: "lock MQTT Will in expected state and session",
        })?;
        let work = Self {
            id,
            version,
            delay_secs,
            closed_at_ms,
            due_at_ms,
            next_wake_ms,
        };
        let waiting = expected_state == WorkState::Waiting;
        if waiting != work.due_at_ms.is_some()
            || waiting != work.closed_at_ms.is_some()
            || (waiting && lease.is_some_and(|l| Some(l.disconnected_at_ms) != closed_at_ms))
        {
            return InternalSnafu {
                message: "inconsistent attached Will deadline",
            }
            .fail();
        }
        Ok(work)
    }

    async fn attached(
        tx: &mut Transaction<'_, MySql>,
        client_id: &str,
        lease: &SessionLease,
    ) -> Result<Option<Self>, BrokerError> {
        match lease.active_will_id {
            Some(id) => Self::lock(tx, client_id, id, Some(lease)).await.map(Some),
            None => Ok(None),
        }
    }

    async fn activate(
        &self,
        tx: &mut Transaction<'_, MySql>,
        epoch: u64,
        now: u64,
    ) -> Result<(), BrokerError> {
        if self.next_wake_ms.is_none_or(|expiry| expiry <= now) {
            return InternalSnafu {
                message: "Will staging reservation expired",
            }
            .fail();
        }
        let result = sqlx::query(
            "UPDATE broker_mqtt_will_work SET session_epoch = ?, state = ?, \
             next_wake_ms = NULL, work_version = work_version + 1 \
             WHERE will_id = ? AND state = ? AND work_version = ?",
        )
        .bind(epoch)
        .bind(WorkState::Armed as u8)
        .bind(self.id.as_bytes().as_slice())
        .bind(WorkState::Staging as u8)
        .bind(self.version)
        .execute(&mut **tx)
        .await
        .context(DatabaseSnafu {
            message: "activate staged Will",
        })?;
        if result.rows_affected() != 1 {
            return InternalSnafu {
                message: "Will activation lost reservation",
            }
            .fail();
        }
        Ok(())
    }

    async fn resolve(
        &self,
        tx: &mut Transaction<'_, MySql>,
        decision: Decision,
        close: u64,
        now: u64,
    ) -> Result<Option<Uuid>, BrokerError> {
        let (state, due, wake) = match decision {
            Decision::Cancel => (WorkState::Cleanup, self.due_at_ms, now),
            Decision::Wait(due) => (WorkState::Waiting, Some(due), due),
            Decision::Release(due) => (WorkState::Ready, Some(due), now),
        };
        let source = if self.closed_at_ms.is_some() {
            WorkState::Waiting
        } else {
            WorkState::Armed
        };
        let result = sqlx::query(
            "UPDATE broker_mqtt_will_work SET state = ?, closed_at_ms = ?, due_at_ms = ?, \
             next_wake_ms = ?, retry_count = 0, work_version = work_version + 1 \
             WHERE will_id = ? AND state = ? AND work_version = ?",
        )
        .bind(state as u8)
        .bind(close)
        .bind(due)
        .bind(wake)
        .bind(self.id.as_bytes().as_slice())
        .bind(source as u8)
        .bind(self.version)
        .execute(&mut **tx)
        .await
        .context(DatabaseSnafu {
            message: "resolve MQTT Will",
        })?;
        if result.rows_affected() != 1 {
            return InternalSnafu {
                message: "lost locked Will transition",
            }
            .fail();
        }
        Ok((state == WorkState::Ready).then_some(self.id))
    }
}

impl MqttStateStore {
    #[allow(clippy::too_many_arguments)]
    pub async fn acquire_session_lease(
        &self,
        client_id: &str,
        broker_id: i32,
        incarnation_id: u64,
        conn_id: u64,
        clean_start: bool,
        session_expiry_secs: u32,
        staged_will_id: Option<Uuid>,
    ) -> Result<LeaseAcquireOutcome, BrokerError> {
        let (outcome, commit) = self
            .acquire_connection(
                client_id,
                SocketId {
                    broker_id,
                    incarnation_id,
                    conn_id,
                },
                clean_start,
                session_expiry_secs,
                staged_will_id,
            )
            .await?;
        commit?;
        Ok(outcome)
    }

    /// Never retry an ambiguous COMMIT as another takeover. The connection
    /// handler needs the candidate owner even then, to close it conditionally.
    pub(crate) async fn acquire_connection(
        &self,
        client_id: &str,
        socket: SocketId,
        clean_start: bool,
        expiry_secs: u32,
        staged: Option<Uuid>,
    ) -> Result<(LeaseAcquireOutcome, Result<(), BrokerError>), BrokerError> {
        for attempt in 0..MAX_TXN_RETRIES {
            match self
                .try_acquire_session_lease(client_id, socket, clean_start, expiry_secs, staged)
                .await
            {
                Err(e) if is_retryable_lease_error(&e) && attempt + 1 < MAX_TXN_RETRIES => {
                    tokio::time::sleep(Duration::from_millis(5 << attempt.min(3))).await;
                }
                result => return result,
            }
        }
        unreachable!("last lease attempt always returns")
    }

    async fn try_acquire_session_lease(
        &self,
        client_id: &str,
        socket: SocketId,
        clean_start: bool,
        expiry_secs: u32,
        staged: Option<Uuid>,
    ) -> Result<(LeaseAcquireOutcome, Result<(), BrokerError>), BrokerError> {
        let mut tx = self.pool.begin().await.context(DatabaseSnafu {
            message: "begin MQTT lease",
        })?;
        let mut old = lock_session(&mut tx, client_id).await?;
        let old_id = old.as_ref().and_then(|l| l.active_will_id);
        if old_id.is_some() && old_id == staged {
            return InternalSnafu {
                message: "cannot reuse active Will ID",
            }
            .fail();
        }
        let mut previous = None;
        let mut reservation = None;
        let mut ids = [old_id, staged];
        ids.sort_unstable();
        for id in ids.into_iter().flatten() {
            if Some(id) == staged {
                reservation = Some(LockedWill::lock(&mut tx, client_id, id, None).await?);
            } else {
                previous = Some(LockedWill::lock(&mut tx, client_id, id, old.as_ref()).await?);
            }
        }
        if self.socket.is_some()
            && lock_broker(&mut tx, socket.broker_id).await?
                != Some((socket.incarnation_id, BROKER_STATE_ALIVE))
        {
            return InternalSnafu {
                message: "fenced MQTT broker incarnation",
            }
            .fail();
        }
        let death = match old.as_ref() {
            Some(l) if l.connected => {
                owner_death_ms(&mut tx, l.broker_id, l.incarnation_id).await?
            }
            _ => None,
        };
        let now = db_now_ms(&mut tx).await?;
        if let (Some(l), Some(death)) = (&mut old, death) {
            l.apply_owner_death(death, now);
        }
        let session_present = old
            .as_ref()
            .is_some_and(|l| resumable(clean_start, l.expiry_secs, l.expires_at_ms, now));
        let session_epoch = old
            .as_ref()
            .map_or(0, |l| l.session_epoch)
            .checked_add(1)
            .ok_or_else(|| {
                InternalSnafu {
                    message: "session epoch exhausted",
                }
                .build()
            })?;
        if let Some(work) = reservation {
            work.activate(&mut tx, session_epoch, now).await?;
        }
        let ready_will_id = if let (Some(work), Some(old)) = (previous, &old) {
            let closed = if old.connected {
                now
            } else {
                old.disconnected_at_ms
            };
            let due = work
                .due_at_ms
                .unwrap_or_else(|| deadline(closed, work.delay_secs, old.expires_at_ms));
            work.resolve(&mut tx, on_takeover(session_present, due, now), closed, now)
                .await?
        } else {
            None
        };
        let cid = client_id.as_bytes();
        // An INSERT must not silently turn into an UPDATE after a concurrent
        // first CONNECT. A duplicate retries from a fresh locked snapshot.
        let stmt = if old.is_some() {
            "UPDATE broker_mqtt_session SET session_epoch = ?, broker_id = ?, incarnation_id = ?, \
             conn_id = ?, expiry_secs = ?, active_will_id = ?, connected = 1, \
             disconnected_at_ms = 0, expires_at_ms = NULL WHERE client_id = ?"
        } else {
            "INSERT INTO broker_mqtt_session \
             (session_epoch, broker_id, incarnation_id, conn_id, expiry_secs, active_will_id, client_id) \
             VALUES (?, ?, ?, ?, ?, ?, ?)"
        };
        sqlx::query(stmt)
            .bind(session_epoch)
            .bind(socket.broker_id)
            .bind(socket.incarnation_id)
            .bind(socket.conn_id)
            .bind(expiry_secs)
            .bind(staged.as_ref().map(|id| id.as_bytes().as_slice()))
            .bind(cid)
            .execute(&mut *tx)
            .await
            .context(DatabaseSnafu {
                message: "install MQTT lease",
            })?;
        if old.is_some() && !session_present {
            for stmt in [
                "DELETE FROM broker_mqtt_subscription WHERE client_id = ?",
                "DELETE FROM broker_mqtt_cursor WHERE client_id = ?",
                "DELETE FROM broker_mqtt_filter_floor WHERE client_id = ?",
                "DELETE FROM broker_mqtt_inflight WHERE client_id = ?",
                "DELETE FROM broker_mqtt_qos2_in WHERE client_id = ?",
            ] {
                sqlx::query(stmt)
                    .bind(cid)
                    .execute(&mut *tx)
                    .await
                    .context(DatabaseSnafu {
                        message: "purge non-resumed session state",
                    })?;
            }
        }
        let outcome = LeaseAcquireOutcome {
            session_epoch,
            session_present,
            previous_disconnected_at_ms: old.as_ref().map_or(now, |l| l.disconnected_at_ms),
            previous_live_owner: old.filter(|l| l.connected),
            ready_will_id,
            lease: SessionLease {
                session_epoch,
                broker_id: socket.broker_id,
                incarnation_id: socket.incarnation_id,
                conn_id: socket.conn_id,
                expiry_secs,
                active_will_id: staged,
                connected: true,
                disconnected_at_ms: 0,
                expires_at_ms: None,
            },
        };
        let commit = tx.commit().await.context(DatabaseSnafu {
            message: "commit MQTT lease",
        });
        Ok((outcome, commit))
    }

    /// Serialize a short synchronous local registration with remote takeovers.
    /// A delayed socket must not evict a newer owner, even after epoch reuse.
    pub(crate) async fn register_if_current<T>(
        &self,
        client_id: &str,
        lease: &SessionLease,
        register: impl FnOnce() -> T,
    ) -> Result<Option<T>, BrokerError> {
        let mut tx = self.pool.begin().await.context(DatabaseSnafu {
            message: "begin MQTT registration",
        })?;
        if lock_session(&mut tx, client_id).await?.as_ref() != Some(lease) {
            return Ok(None);
        }
        let result = register();
        // No writes. Even if releasing the read lock fails, the entry belongs
        // to this socket and must be returned to its teardown path.
        let _ = tx.rollback().await;
        Ok(Some(result))
    }

    pub async fn disconnect_session(
        &self,
        close: &PendingClose,
    ) -> Result<DisconnectOutcome, BrokerError> {
        if take_failpoint(&self.fail_next_disconnects) {
            return InternalSnafu {
                message: "injected disconnect_session failure",
            }
            .fail();
        }
        self.close_session(&close.client_id, &close.lease, Close::Local(close))
            .await
    }

    pub async fn recover_orphaned_session(
        &self,
        client_id: &str,
        expected: &SessionLease,
        _closed_at_ms: u64,
    ) -> Result<Option<OrphanRecoveryOutcome>, BrokerError> {
        if take_failpoint(&self.fail_next_orphan_recoveries) {
            return InternalSnafu {
                message: "injected recover_orphaned_session failure",
            }
            .fail();
        }
        match self
            .close_session(client_id, expected, Close::Orphan)
            .await?
        {
            DisconnectOutcome::Superseded => Ok(None),
            DisconnectOutcome::Updated { ready_will_id } => {
                Ok(Some(OrphanRecoveryOutcome { ready_will_id }))
            }
        }
    }

    async fn close_session(
        &self,
        client_id: &str,
        expected: &SessionLease,
        close: Close<'_>,
    ) -> Result<DisconnectOutcome, BrokerError> {
        let mut tx = self.pool.begin().await.context(DatabaseSnafu {
            message: "begin MQTT close",
        })?;
        if !expected.connected || lock_session(&mut tx, client_id).await?.as_ref() != Some(expected)
        {
            return Ok(DisconnectOutcome::Superseded);
        }
        let work = LockedWill::attached(&mut tx, client_id, expected).await?;
        let death = owner_death_ms(&mut tx, expected.broker_id, expected.incarnation_id).await?;
        let sent = Instant::now();
        let now = db_now_ms(&mut tx).await?;
        let clock = ClockSample {
            sent,
            db_ms: now,
            received: Instant::now(),
        };
        let Some(EffectiveClose {
            closed,
            expiry,
            decision,
            cursors,
        }) = close.effective(&clock, death, expected.expiry_secs)
        else {
            return Ok(DisconnectOutcome::Superseded);
        };
        let end = compute_expires_at(closed, expiry);
        let mut attached = None;
        let mut ready_will_id = None;
        if let Some(work) = work {
            let action = on_close(decision, deadline(closed, work.delay_secs, end), now);
            if matches!(action, Decision::Wait(_)) {
                attached = Some(work.id);
            }
            ready_will_id = work.resolve(&mut tx, action, closed, now).await?;
        }
        if end.is_some_and(|end| end <= now) {
            delete_session(&mut tx, client_id).await?;
        } else {
            upsert_cursors(&mut tx, client_id.as_bytes(), cursors, closed).await?;
            sqlx::query(
                "UPDATE broker_mqtt_session SET connected = 0, expiry_secs = ?, disconnected_at_ms = ?, \
                 expires_at_ms = ?, active_will_id = ? WHERE client_id = ?",
            )
            .bind(expiry)
            .bind(closed)
            .bind(end)
            .bind(attached.as_ref().map(|id| id.as_bytes().as_slice()))
            .bind(client_id.as_bytes())
            .execute(&mut *tx)
            .await
            .context(DatabaseSnafu { message: "mark MQTT session disconnected" })?;
        }
        tx.commit().await.context(DatabaseSnafu {
            message: "commit MQTT close",
        })?;
        Ok(DisconnectOutcome::Updated { ready_will_id })
    }

    pub async fn promote_waiting_will(&self, work: &WillWork) -> Result<bool, BrokerError> {
        let mut tx = self.pool.begin().await.context(DatabaseSnafu {
            message: "begin Will timer",
        })?;
        let Some(lease) = lock_session(&mut tx, &work.client_id).await? else {
            return Ok(false);
        };
        if lease.connected
            || lease.active_will_id != Some(work.will_id)
            || Some(lease.session_epoch) != work.session_epoch
            || work.state != WorkState::Waiting
        {
            return Ok(false);
        }
        let current =
            LockedWill::lock(&mut tx, &work.client_id, work.will_id, Some(&lease)).await?;
        let now = db_now_ms(&mut tx).await?;
        let Some(due) = current.due_at_ms else {
            return Ok(false);
        };
        if current.version != work.work_version || due > now {
            return Ok(false);
        }
        current
            .resolve(
                &mut tx,
                Decision::Release(due),
                lease.disconnected_at_ms,
                now,
            )
            .await?;
        sqlx::query("UPDATE broker_mqtt_session SET active_will_id = NULL WHERE client_id = ?")
            .bind(work.client_id.as_bytes())
            .execute(&mut *tx)
            .await
            .context(DatabaseSnafu {
                message: "detach due MQTT Will",
            })?;
        tx.commit().await.context(DatabaseSnafu {
            message: "commit Will timer",
        })?;
        Ok(true)
    }

    pub async fn expire_session(
        &self,
        client_id: &str,
        expected: &SessionLease,
    ) -> Result<Option<Uuid>, BrokerError> {
        let mut tx = self.pool.begin().await.context(DatabaseSnafu {
            message: "begin MQTT GC",
        })?;
        if expected.connected || lock_session(&mut tx, client_id).await?.as_ref() != Some(expected)
        {
            return Ok(None);
        }
        let work = LockedWill::attached(&mut tx, client_id, expected).await?;
        let now = db_now_ms(&mut tx).await?;
        let Some(end) = expected.expires_at_ms.filter(|end| *end <= now) else {
            return Ok(None);
        };
        let mut ready = None;
        if let Some(work) = work {
            let due = work.due_at_ms.unwrap_or(end).min(end);
            ready = work
                .resolve(
                    &mut tx,
                    Decision::Release(due),
                    expected.disconnected_at_ms,
                    now,
                )
                .await?;
        }
        delete_session(&mut tx, client_id).await?;
        tx.commit().await.context(DatabaseSnafu {
            message: "commit MQTT GC",
        })?;
        Ok(ready)
    }

    pub async fn list_expired_sessions(
        &self,
        now_ms: u64,
        after: Option<(u64, &str)>,
        limit: u32,
    ) -> Result<Vec<(String, SessionLease)>, BrokerError> {
        let (expiry, client_id) = after.unwrap_or_default();
        sqlx::query(
            "SELECT client_id, session_epoch, broker_id, incarnation_id, conn_id, connected, expiry_secs, \
             disconnected_at_ms, expires_at_ms, active_will_id FROM broker_mqtt_session \
             WHERE connected = 0 AND expires_at_ms <= ? AND \
             (expires_at_ms > ? OR (expires_at_ms = ? AND client_id > ?)) \
             ORDER BY expires_at_ms, client_id LIMIT ?",
        )
        .bind(now_ms).bind(expiry).bind(expiry).bind(client_id.as_bytes()).bind(limit)
        .fetch_all(&self.pool).await.context(DatabaseSnafu { message: "page expired MQTT sessions" })?
        .iter().map(session_entry).collect()
    }

    pub async fn list_connected_owners(
        &self,
        after: Option<(i32, u64)>,
        limit: u32,
    ) -> Result<Vec<(i32, u64)>, BrokerError> {
        let (broker, incarnation) = after.unwrap_or((i32::MIN, 0));
        sqlx::query_as(
            "SELECT DISTINCT broker_id, incarnation_id FROM broker_mqtt_session WHERE connected = 1 \
             AND (broker_id > ? OR (broker_id = ? AND incarnation_id > ?)) \
             ORDER BY broker_id, incarnation_id LIMIT ?",
        )
        .bind(broker).bind(broker).bind(incarnation).bind(limit)
        .fetch_all(&self.pool).await.context(DatabaseSnafu { message: "page connected MQTT owners" })
    }

    pub async fn list_connected_sessions_by_broker(
        &self,
        broker_id: i32,
        incarnation_id: u64,
        after: Option<&str>,
        limit: u32,
    ) -> Result<Vec<(String, SessionLease)>, BrokerError> {
        sqlx::query(
            "SELECT client_id, session_epoch, broker_id, incarnation_id, conn_id, connected, expiry_secs, \
             disconnected_at_ms, expires_at_ms, active_will_id FROM broker_mqtt_session \
             WHERE connected = 1 AND broker_id = ? AND incarnation_id = ? AND client_id > ? \
             ORDER BY client_id LIMIT ?",
        )
        .bind(broker_id).bind(incarnation_id).bind(after.unwrap_or_default().as_bytes()).bind(limit)
        .fetch_all(&self.pool).await.context(DatabaseSnafu { message: "page MQTT owner sessions" })?
        .iter().map(session_entry).collect()
    }
}

async fn delete_session(
    tx: &mut Transaction<'_, MySql>,
    client_id: &str,
) -> Result<(), BrokerError> {
    // Will work has no cascading FK. We have already resolved any attached ID.
    sqlx::query("DELETE FROM broker_mqtt_session WHERE client_id = ?")
        .bind(client_id.as_bytes())
        .execute(&mut **tx)
        .await
        .context(DatabaseSnafu {
            message: "delete ended MQTT session",
        })?;
    Ok(())
}

fn session_entry(row: &MySqlRow) -> Result<(String, SessionLease), BrokerError> {
    let id = row.try_get("client_id").context(DatabaseSnafu {
        message: "decode MQTT client ID",
    })?;
    Ok((
        String::from_utf8(id).map_err(|_| {
            InternalSnafu {
                message: "invalid MQTT client ID in session",
            }
            .build()
        })?,
        decode_session_row(row)?,
    ))
}

#[cfg(test)]
mod tests {
    use super::*;
    use broker_core::config::BrokerConfig;
    use broker_core::metadata::BrokerMetadataStore;

    #[test]
    fn delayed_sql_reply_cannot_backdate_cancel_before_confirmed_death() {
        let start = Instant::now();
        let clock = ClockSample {
            sent: start + Duration::from_secs(20),
            db_ms: 20_000,
            received: start + Duration::from_secs(25),
        };
        let mut close = PendingClose {
            client_id: "fenced".into(),
            lease: SessionLease {
                session_epoch: 1,
                broker_id: 2,
                incarnation_id: 3,
                conn_id: 4,
                connected: true,
                expiry_secs: 60,
                disconnected_at_ms: 0,
                expires_at_ms: None,
                active_will_id: Some(Uuid::new_v4()),
            },
            observed: start + Duration::from_secs(12),
            expiry_secs: 0,
            decision: CloseDecision::Cancel,
            cursors: vec![(StreamId(1), 3)],
        };
        assert_eq!(clock.observation_ms(close.observed), 7_000..=12_000);
        for death in [10_000, 12_000] {
            let late = Close::Local(&close)
                .effective(&clock, Some(death), 60)
                .unwrap();
            assert_eq!(
                (late.closed, late.expiry, late.decision),
                (death, 60, CloseDecision::Trigger)
            );
            assert!(late.cursors.is_empty());
        }
        close.observed = start + Duration::from_millis(9_999);
        let retry = Close::Local(&close)
            .effective(&clock, Some(10_000), 60)
            .unwrap();
        assert_eq!(retry.closed, 9_999);
        assert_eq!((retry.expiry, retry.decision), (0, CloseDecision::Cancel));
        assert_eq!(retry.cursors, close.cursors);
        assert!(Close::Orphan.effective(&clock, None, 60).is_none());
    }

    #[test]
    fn takeover_before_recovery_uses_confirmed_death_for_both_clocks() {
        for (expiry, delay, present, expected) in [
            (30, 5, true, Decision::Release(6_000)),
            (5, 30, false, Decision::Release(6_000)),
            (30, 30, true, Decision::Cancel),
        ] {
            let mut old = SessionLease {
                session_epoch: 1,
                broker_id: 2,
                incarnation_id: 3,
                conn_id: 4,
                connected: true,
                expiry_secs: expiry,
                disconnected_at_ms: 0,
                expires_at_ms: None,
                active_will_id: Some(Uuid::new_v4()),
            };
            let now = 10_000;
            old.apply_owner_death(1_000, now);
            assert!(!old.connected);
            let resume = resumable(false, old.expiry_secs, old.expires_at_ms, now);
            let due = deadline(old.disconnected_at_ms, delay, old.expires_at_ms);
            assert_eq!(resume, present);
            assert_eq!(on_takeover(resume, due, now), expected);
        }
    }

    #[tokio::test]
    #[ignore = "requires an isolated MYSQL_DATABASE"]
    async fn stale_closes_and_timers_cannot_touch_a_recreated_epoch() {
        let metadata = BrokerMetadataStore::connect(&BrokerConfig::default().mysql_url(), 2)
            .await
            .unwrap();
        metadata.migrate().await.unwrap();
        let store = MqttStateStore::new(&metadata);
        let client = Uuid::new_v4().to_string();
        let id = Uuid::new_v4();
        store.reserve_will(&client, id, 60).await.unwrap();
        let old = store
            .acquire_session_lease(&client, 1, 10, 1, true, 60, Some(id))
            .await
            .unwrap();
        let close = PendingClose {
            client_id: client.clone(),
            lease: old.lease,
            observed: Instant::now(),
            expiry_secs: 60,
            decision: CloseDecision::Trigger,
            cursors: vec![(StreamId(1), 100)],
        };
        assert_eq!(
            store.disconnect_session(&close).await.unwrap(),
            DisconnectOutcome::Updated {
                ready_will_id: None
            }
        );
        let waiting = store.load_will_work(id).await.unwrap().unwrap();
        assert_eq!(waiting.state, WorkState::Waiting);
        assert_eq!(store.list_cursors(&client).await.unwrap(), close.cursors);
        assert!(!store.promote_waiting_will(&waiting).await.unwrap());

        // End the session early and then delete its zero-expiry replacement.
        let clean = store
            .acquire_session_lease(&client, 1, 10, 2, true, 0, None)
            .await
            .unwrap();
        assert_eq!(clean.ready_will_id, Some(id));
        let normal = PendingClose {
            lease: clean.lease,
            expiry_secs: 0,
            decision: CloseDecision::Cancel,
            ..close.clone()
        };
        store.disconnect_session(&normal).await.unwrap();
        assert!(store.load_session(&client).await.unwrap().is_none());

        let new = store
            .acquire_session_lease(&client, 1, 10, 3, false, 0, None)
            .await
            .unwrap();
        assert_eq!(new.session_epoch, close.lease.session_epoch);
        assert_eq!(
            store.disconnect_session(&close).await.unwrap(),
            DisconnectOutcome::Superseded
        );
        assert!(!store.promote_waiting_will(&waiting).await.unwrap());
        assert_eq!(
            store.load_session(&client).await.unwrap(),
            Some(new.lease.clone())
        );
        assert!(store.list_cursors(&client).await.unwrap().is_empty());
        let ready = store.load_will_work(id).await.unwrap().unwrap();
        assert_eq!(ready.state, WorkState::Ready);
        assert_eq!(ready.closed_at_ms, waiting.closed_at_ms);
        assert!(ready.due_at_ms < waiting.due_at_ms);

        store
            .disconnect_session(&PendingClose {
                lease: new.lease,
                ..normal
            })
            .await
            .unwrap();
        assert!(store.finish_will(&ready).await.unwrap());
        let cleanup = store.load_will_work(id).await.unwrap().unwrap();
        assert!(store.remove_will_work(&cleanup).await.unwrap());
    }
}
