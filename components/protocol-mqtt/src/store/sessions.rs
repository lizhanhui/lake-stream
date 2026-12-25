//! Authoritative KV session lease and Will lifecycle transitions (`NS_SESSION = 4`),
//! paired with monotonic revision-fenced SQL discovery projections (`broker_mqtt_session_index`,
//! `broker_mqtt_will_work`, and `broker_mqtt_purge_work`).

use std::ops::RangeInclusive;
use std::sync::atomic::Ordering;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use broker_core::cluster::{BROKER_STATE_ALIVE, owner_death_ms};
use broker_core::errors::{BrokerError, DatabaseSnafu, InternalSnafu};
use broker_kv::{Condition, Error as KvError, Mutation};
use common::types::StreamId;
use snafu::ResultExt;
use sqlx::{MySqlConnection, Row, mysql::MySqlRow};
use uuid::Uuid;

use super::decisions::{
    CloseDecision, Decision, compute_expires_at, deadline, on_close, on_takeover, resumable,
};
use super::{MAX_TXN_RETRIES, MqttStateStore, SessionLease, take_failpoint};
use crate::session_store::{
    AttachedWill, CursorRecord, MAX_CLOSE_INLINE_CURSORS, PurgeMarker, SessionRoot, WillDecision,
    cursor_key, purge_marker_key, root_key, will_decision_key,
};
use crate::will_work::{WillWork, WorkState, db_now_ms};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct SocketId {
    pub broker_id: i32,
    pub incarnation_id: u64,
    pub conn_id: u64,
}

impl SessionLease {
    pub(crate) fn from_kv(root: SessionRoot, root_revision: u64) -> Self {
        Self {
            generation: root.generation,
            root_revision,
            session_epoch: root.session_epoch,
            broker_id: root.broker_id,
            incarnation_id: root.incarnation_id,
            conn_id: root.conn_id,
            connected: root.connected,
            expiry_secs: root.expiry_secs,
            disconnected_at_ms: root.disconnected_at_ms,
            expires_at_ms: root.expires_at_ms,
            active_will_id: root.active_will.map(|w| w.will_id),
        }
    }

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
    pub generation: Uuid,
    pub root_revision: u64,
    pub session_epoch: u64,
    pub session_present: bool,
    pub previous_live_owner: Option<SessionLease>,
    pub previous_disconnected_at_ms: u64,
    pub ready_will_id: Option<Uuid>,
    pub purge_generation: Option<Uuid>,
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

#[derive(Clone, Copy)]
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

fn unix_now_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis() as u64
}

async fn read_death_and_now(
    pool: &sqlx::MySqlPool,
    broker_id: i32,
    incarnation_id: u64,
) -> Result<(Option<u64>, ClockSample), BrokerError> {
    let mut tx = pool.begin().await.context(DatabaseSnafu {
        message: "begin MQTT death/clock read",
    })?;
    let death = owner_death_ms(&mut tx, broker_id, incarnation_id).await?;
    let sent = Instant::now();
    let db_ms = db_now_ms(&mut tx).await?;
    let received = Instant::now();
    let _ = tx.rollback().await;
    Ok((
        death,
        ClockSample {
            sent,
            db_ms,
            received,
        },
    ))
}

async fn read_sql_now(pool: &sqlx::MySqlPool) -> Result<u64, BrokerError> {
    let mut conn: sqlx::pool::PoolConnection<sqlx::MySql> =
        pool.acquire().await.context(DatabaseSnafu {
            message: "acquire MQTT clock connection",
        })?;
    let inner: &mut MySqlConnection = &mut conn;
    db_now_ms(inner).await
}

fn will_decision_from_action(
    action: Decision,
    generation: Uuid,
    session_epoch: u64,
    delay_secs: u32,
    closed_at_ms: u64,
) -> WillDecision {
    match action {
        Decision::Cancel => WillDecision::Cancelled {
            generation,
            session_epoch,
        },
        Decision::Wait(due_at_ms) => WillDecision::Waiting {
            generation,
            session_epoch,
            delay_secs,
            closed_at_ms,
            due_at_ms,
        },
        Decision::Release(due_at_ms) => WillDecision::Ready {
            generation,
            session_epoch,
            closed_at_ms,
            due_at_ms,
        },
    }
}

impl MqttStateStore {
    /// Load the authoritative session lease from KV `NS_SESSION = 4` (`b"s"`). Zero SQL.
    pub async fn load_session(&self, client_id: &str) -> Result<Option<SessionLease>, BrokerError> {
        let Some((root, rev)) = self.sessions.get_root(client_id).await? else {
            return Ok(None);
        };
        Ok(Some(SessionLease::from_kv(root, rev)))
    }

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
        let staged = match staged_will_id {
            Some(id) => {
                let delay_secs = self
                    .load_will_work(id)
                    .await?
                    .map(|w| w.delay_secs)
                    .ok_or_else(|| {
                        InternalSnafu {
                            message: "staged MQTT Will reservation missing",
                        }
                        .build()
                    })?;
                Some((id, delay_secs))
            }
            None => None,
        };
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
                staged,
                None,
            )
            .await?;
        commit?;
        Ok(outcome)
    }

    /// Acquire a session lease atomically in KV `NS_SESSION = 4`, then project forward into SQL
    /// discovery indexes before returning. Never retries an ambiguous commit as another takeover.
    pub(crate) async fn acquire_connection(
        &self,
        client_id: &str,
        socket: SocketId,
        clean_start: bool,
        expiry_secs: u32,
        staged: Option<(Uuid, u32)>,
        staging_deadline: Option<Instant>,
    ) -> Result<(LeaseAcquireOutcome, Result<(), BrokerError>), BrokerError> {
        crate::session_store::SessionStore::validate_client_id(client_id)?;
        let table = self.sessions.table();

        for attempt in 0..MAX_TXN_RETRIES {
            if staging_deadline.is_some_and(|d| Instant::now() >= d) {
                return InternalSnafu {
                    message: "Will staging reservation deadline elapsed before KV activation",
                }
                .fail();
            }

            let old_kv = self.sessions.get_root(client_id).await?;
            let old_will_kv = match &old_kv {
                Some((root, _)) => match &root.active_will {
                    Some(aw) => {
                        if staged.is_some_and(|(sid, _)| sid == aw.will_id) {
                            return InternalSnafu {
                                message: "cannot reuse active Will ID",
                            }
                            .fail();
                        }
                        let Some(wd) = self
                            .sessions
                            .get_will_decision(client_id, aw.will_id)
                            .await?
                        else {
                            if let Some(m) = &self.metrics {
                                m.mqtt_session_corrupt_records_total
                                    .fetch_add(1, Ordering::Relaxed);
                            }
                            return InternalSnafu {
                                message: "attached MQTT WillDecision missing in KV",
                            }
                            .fail();
                        };
                        Some((aw.will_id, wd))
                    }
                    None => None,
                },
                None => None,
            };

            let (death, now) = match &old_kv {
                Some((root, _)) if root.connected => {
                    let (d, clock) =
                        read_death_and_now(&self.pool, root.broker_id, root.incarnation_id).await?;
                    (d, clock.db_ms)
                }
                Some(_) => (None, read_sql_now(&self.pool).await?),
                None if staged.is_some() => (None, read_sql_now(&self.pool).await?),
                None => (None, unix_now_ms()),
            };

            let mut old_lease = old_kv
                .as_ref()
                .map(|(root, rev)| SessionLease::from_kv(root.clone(), *rev));
            if let (Some(l), Some(death_ms)) = (&mut old_lease, death) {
                l.apply_owner_death(death_ms, now);
            }

            let session_present = old_lease
                .as_ref()
                .is_some_and(|l| resumable(clean_start, l.expiry_secs, l.expires_at_ms, now));
            let new_generation = if session_present {
                old_lease.as_ref().unwrap().generation
            } else {
                Uuid::new_v4()
            };
            let new_epoch = old_lease
                .as_ref()
                .map_or(0, |l| l.session_epoch)
                .checked_add(1)
                .ok_or_else(|| {
                    InternalSnafu {
                        message: "session epoch exhausted",
                    }
                    .build()
                })?;

            let new_root = SessionRoot {
                generation: new_generation,
                session_epoch: new_epoch,
                broker_id: socket.broker_id,
                incarnation_id: socket.incarnation_id,
                conn_id: socket.conn_id,
                connected: true,
                expiry_secs,
                disconnected_at_ms: 0,
                expires_at_ms: None,
                active_will: staged.map(|(will_id, delay_secs)| AttachedWill {
                    will_id,
                    delay_secs,
                    closed_at_ms: None,
                    due_at_ms: None,
                }),
            };

            // Build single-group atomic KV batch (§7.1).
            let mut ops = Vec::with_capacity(4);
            let root_cond = match &old_kv {
                Some((_, old_rev)) => Condition::Revision(*old_rev),
                None => Condition::Absent,
            };
            ops.push(Mutation::put(root_key(table, client_id), new_root.encode()?).when(root_cond));

            let staged_op_idx = if let Some((staged_id, delay_secs)) = staged {
                let armed = WillDecision::Armed {
                    generation: new_generation,
                    session_epoch: new_epoch,
                    delay_secs,
                };
                let idx = ops.len();
                ops.push(
                    Mutation::put(
                        will_decision_key(table, client_id, staged_id),
                        armed.encode(staged_id)?,
                    )
                    .when(Condition::Absent),
                );
                Some((idx, staged_id, armed))
            } else {
                None
            };

            let resolved_old_will = if let (
                Some((old_will_id, (_old_dec, old_will_rev))),
                Some(old_l),
                Some((old_root, _)),
            ) = (&old_will_kv, &old_lease, &old_kv)
            {
                let aw = old_root.active_will.as_ref().unwrap();
                let closed = if old_l.connected {
                    now
                } else {
                    old_l.disconnected_at_ms
                };
                let due = aw
                    .due_at_ms
                    .unwrap_or_else(|| deadline(closed, aw.delay_secs, old_l.expires_at_ms));
                let action = on_takeover(session_present, due, now);
                let next_decision = will_decision_from_action(
                    action,
                    old_l.generation,
                    old_l.session_epoch,
                    aw.delay_secs,
                    closed,
                );
                ops.push(
                    Mutation::put(
                        will_decision_key(table, client_id, *old_will_id),
                        next_decision.encode(*old_will_id)?,
                    )
                    .when(Condition::Revision(*old_will_rev)),
                );
                Some((*old_will_id, next_decision))
            } else {
                None
            };

            let purge_generation = if let Some((old_root, _)) = &old_kv
                && !session_present
            {
                let marker = PurgeMarker {
                    generation: old_root.generation,
                    created_at_ms: now,
                };
                ops.push(
                    Mutation::put(
                        purge_marker_key(table, client_id, old_root.generation),
                        marker.encode()?,
                    )
                    .when(Condition::Absent),
                );
                Some(old_root.generation)
            } else {
                None
            };

            let op_id = Uuid::new_v4();
            let commit_rev = match self.sessions.write_with_idempotent_retry(op_id, &ops).await {
                Ok(rev) => rev,
                Err(KvError::Conflict { index, .. }) => {
                    if let Some((s_idx, staged_id, _)) = staged_op_idx
                        && index == s_idx
                        && let Some((WillDecision::Aborted { .. }, _)) = self
                            .sessions
                            .get_will_decision(client_id, staged_id)
                            .await?
                    {
                        return InternalSnafu {
                            message: "Will staging reservation aborted by reaper",
                        }
                        .fail();
                    }
                    if let Some(m) = &self.metrics {
                        m.mqtt_session_cas_conflicts_total
                            .fetch_add(1, Ordering::Relaxed);
                    }
                    if attempt + 1 < MAX_TXN_RETRIES {
                        tokio::time::sleep(Duration::from_millis(5 << attempt.min(3))).await;
                        continue;
                    }
                    return Err(broker_kv::ConflictSnafu { index }.build().into());
                }
                Err(KvError::UnknownOutcome { .. }) => {
                    if let Some(m) = &self.metrics {
                        m.mqtt_session_unknown_outcomes_total
                            .fetch_add(1, Ordering::Relaxed);
                    }
                    // Reload `b"s"` to see whether our atomic lease actually committed!
                    if let Some((cur_root, cur_rev)) = self.sessions.get_root(client_id).await?
                        && cur_root.broker_id == socket.broker_id
                        && cur_root.incarnation_id == socket.incarnation_id
                        && cur_root.conn_id == socket.conn_id
                        && cur_root.active_will.map(|w| w.will_id) == staged.map(|(id, _)| id)
                    {
                        cur_rev
                    } else {
                        return Err(broker_kv::UnknownOutcomeSnafu.build().into());
                    }
                }
                Err(e) => return Err(e.into()),
            };

            let ready_will_id = resolved_old_will
                .and_then(|(id, dec)| matches!(dec, WillDecision::Ready { .. }).then_some(id));
            let lease = SessionLease::from_kv(new_root.clone(), commit_rev);
            let outcome = LeaseAcquireOutcome {
                generation: new_generation,
                root_revision: commit_rev,
                session_epoch: new_epoch,
                session_present,
                previous_disconnected_at_ms: old_lease
                    .as_ref()
                    .map_or(now, |l| l.disconnected_at_ms),
                previous_live_owner: old_lease.filter(|l| l.connected),
                ready_will_id,
                purge_generation,
                lease,
            };

            // Pre-CONNACK SQL discovery sync & broker-liveness barrier (§10.2).
            let sync_result = async {
                let inserted = self
                    .sync_session_index_connected(
                        client_id,
                        &new_root,
                        commit_rev,
                        self.socket.is_some(),
                    )
                    .await?;
                if self.socket.is_some() && !inserted {
                    return InternalSnafu {
                        message: "fenced MQTT broker incarnation or superseded lease",
                    }
                    .fail();
                }
                if let Some((_, staged_id, armed)) = staged_op_idx {
                    self.sync_will_work_from_decision(client_id, staged_id, armed, commit_rev, now)
                        .await?;
                }
                if let Some((old_will_id, next_dec)) = resolved_old_will {
                    self.sync_will_work_from_decision(
                        client_id,
                        old_will_id,
                        next_dec,
                        commit_rev,
                        now,
                    )
                    .await?;
                }
                if let Some(old_gen) = purge_generation {
                    self.enqueue_purge_work(client_id, old_gen, now, now)
                        .await?;
                }
                Ok(())
            }
            .await;

            if sync_result.is_err()
                && let Some(m) = &self.metrics
            {
                m.mqtt_session_sql_index_sync_errors_total
                    .fetch_add(1, Ordering::Relaxed);
            }

            return Ok((outcome, sync_result));
        }

        unreachable!("last lease attempt always returns")
    }

    /// Single-statement, deadlock-free `broker_mqtt_session_index` upsert (§10.2).
    /// When `require_broker_alive` is true, joins `broker_node` (`state = ALIVE`) so a fenced
    /// incarnation returns `Ok(false)` (0 rows affected) and never sends `CONNACK`.
    async fn sync_session_index_connected(
        &self,
        client_id: &str,
        root: &SessionRoot,
        kv_revision: u64,
        require_broker_alive: bool,
    ) -> Result<bool, BrokerError> {
        let active_will = root.active_will.map(|w| w.will_id);
        let result = if require_broker_alive {
            sqlx::query(
                "INSERT INTO broker_mqtt_session_index \
                 (client_id, kv_revision, generation, session_epoch, \
                  broker_id, incarnation_id, conn_id, connected, expires_at_ms, active_will_id) \
                 SELECT ?, ?, ?, ?, ?, ?, ?, 1, NULL, ? \
                 FROM broker_node AS bn \
                 WHERE bn.broker_id = ? AND bn.incarnation_id = ? AND bn.state = ? \
                 ON DUPLICATE KEY UPDATE \
                 generation     = IF(VALUES(kv_revision) > broker_mqtt_session_index.kv_revision, VALUES(generation), broker_mqtt_session_index.generation), \
                 session_epoch  = IF(VALUES(kv_revision) > broker_mqtt_session_index.kv_revision, VALUES(session_epoch), broker_mqtt_session_index.session_epoch), \
                 broker_id      = IF(VALUES(kv_revision) > broker_mqtt_session_index.kv_revision, VALUES(broker_id), broker_mqtt_session_index.broker_id), \
                 incarnation_id = IF(VALUES(kv_revision) > broker_mqtt_session_index.kv_revision, VALUES(incarnation_id), broker_mqtt_session_index.incarnation_id), \
                 conn_id        = IF(VALUES(kv_revision) > broker_mqtt_session_index.kv_revision, VALUES(conn_id), broker_mqtt_session_index.conn_id), \
                 connected      = IF(VALUES(kv_revision) > broker_mqtt_session_index.kv_revision, VALUES(connected), broker_mqtt_session_index.connected), \
                 expires_at_ms  = IF(VALUES(kv_revision) > broker_mqtt_session_index.kv_revision, VALUES(expires_at_ms), broker_mqtt_session_index.expires_at_ms), \
                 active_will_id = IF(VALUES(kv_revision) > broker_mqtt_session_index.kv_revision, VALUES(active_will_id), broker_mqtt_session_index.active_will_id), \
                 kv_revision    = GREATEST(broker_mqtt_session_index.kv_revision, VALUES(kv_revision))",
            )
            .bind(client_id.as_bytes())
            .bind(kv_revision)
            .bind(root.generation.as_bytes().as_slice())
            .bind(root.session_epoch)
            .bind(root.broker_id)
            .bind(root.incarnation_id)
            .bind(root.conn_id)
            .bind(active_will.as_ref().map(|id| id.as_bytes().as_slice()))
            .bind(root.broker_id)
            .bind(root.incarnation_id)
            .bind(BROKER_STATE_ALIVE)
            .execute(&self.pool)
            .await
            .context(DatabaseSnafu {
                message: "sync connected MQTT session index",
            })?
        } else {
            sqlx::query(
                "INSERT INTO broker_mqtt_session_index \
                 (client_id, kv_revision, generation, session_epoch, \
                  broker_id, incarnation_id, conn_id, connected, expires_at_ms, active_will_id) \
                 VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?) \
                 ON DUPLICATE KEY UPDATE \
                 generation     = IF(VALUES(kv_revision) > kv_revision, VALUES(generation), generation), \
                 session_epoch  = IF(VALUES(kv_revision) > kv_revision, VALUES(session_epoch), session_epoch), \
                 broker_id      = IF(VALUES(kv_revision) > kv_revision, VALUES(broker_id), broker_id), \
                 incarnation_id = IF(VALUES(kv_revision) > kv_revision, VALUES(incarnation_id), incarnation_id), \
                 conn_id        = IF(VALUES(kv_revision) > kv_revision, VALUES(conn_id), conn_id), \
                 connected      = IF(VALUES(kv_revision) > kv_revision, VALUES(connected), connected), \
                 expires_at_ms  = IF(VALUES(kv_revision) > kv_revision, VALUES(expires_at_ms), expires_at_ms), \
                 active_will_id = IF(VALUES(kv_revision) > kv_revision, VALUES(active_will_id), active_will_id), \
                 kv_revision    = GREATEST(kv_revision, VALUES(kv_revision))",
            )
            .bind(client_id.as_bytes())
            .bind(kv_revision)
            .bind(root.generation.as_bytes().as_slice())
            .bind(root.session_epoch)
            .bind(root.broker_id)
            .bind(root.incarnation_id)
            .bind(root.conn_id)
            .bind(u8::from(root.connected))
            .bind(root.expires_at_ms)
            .bind(active_will.as_ref().map(|id| id.as_bytes().as_slice()))
            .execute(&self.pool)
            .await
            .context(DatabaseSnafu {
                message: "sync MQTT session index",
            })?
        };
        Ok(result.rows_affected() > 0)
    }

    pub(crate) async fn reconcile_session_index_from_kv(
        &self,
        client_id: &str,
        root: &SessionRoot,
        kv_revision: u64,
    ) -> Result<(), BrokerError> {
        let _ = self
            .sync_session_index_connected(client_id, root, kv_revision, false)
            .await?;
        Ok(())
    }

    pub(crate) async fn delete_session_index_up_to(
        &self,
        client_id: &str,
        kv_revision: u64,
    ) -> Result<(), BrokerError> {
        sqlx::query(
            "DELETE FROM broker_mqtt_session_index WHERE client_id = ? AND kv_revision <= ?",
        )
        .bind(client_id.as_bytes())
        .bind(kv_revision)
        .execute(&self.pool)
        .await
        .context(DatabaseSnafu {
            message: "delete ended MQTT session index",
        })?;
        Ok(())
    }

    /// Lock-free linearizable registration recheck (zero SQL): confirms KV `b"s"` is still at
    /// `lease.root_revision` and belongs to `lease.socket()`.
    pub(crate) async fn confirm_lease_current(
        &self,
        client_id: &str,
        lease: &SessionLease,
    ) -> Result<bool, BrokerError> {
        Ok(self.load_session(client_id).await?.as_ref() == Some(lease))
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
        if !expected.connected {
            return Ok(DisconnectOutcome::Superseded);
        }
        let table = self.sessions.table();

        for attempt in 0..MAX_TXN_RETRIES {
            let Some((root, cur_rev)) = self.sessions.get_root(client_id).await? else {
                // Reconcile any stale SQL index row left behind by a crashed prior close.
                let _ = self
                    .delete_session_index_up_to(client_id, expected.root_revision)
                    .await;
                return Ok(DisconnectOutcome::Superseded);
            };
            if !root.connected
                || cur_rev != expected.root_revision
                || root.generation != expected.generation
                || root.session_epoch != expected.session_epoch
                || root.broker_id != expected.broker_id
                || root.incarnation_id != expected.incarnation_id
                || root.conn_id != expected.conn_id
            {
                if cur_rev > expected.root_revision {
                    let _ = self
                        .reconcile_session_index_from_kv(client_id, &root, cur_rev)
                        .await;
                }
                return Ok(DisconnectOutcome::Superseded);
            }

            let attached_will = match &root.active_will {
                Some(aw) => {
                    let Some((_wd, will_rev)) = self
                        .sessions
                        .get_will_decision(client_id, aw.will_id)
                        .await?
                    else {
                        if let Some(m) = &self.metrics {
                            m.mqtt_session_corrupt_records_total
                                .fetch_add(1, Ordering::Relaxed);
                        }
                        return InternalSnafu {
                            message: "attached MQTT WillDecision missing on close",
                        }
                        .fail();
                    };
                    Some((*aw, will_rev))
                }
                None => None,
            };

            let (death, clock) =
                read_death_and_now(&self.pool, expected.broker_id, expected.incarnation_id).await?;
            let now = clock.db_ms;
            let Some(EffectiveClose {
                closed,
                expiry,
                decision,
                cursors,
            }) = close.effective(&clock, death, root.expiry_secs)
            else {
                return Ok(DisconnectOutcome::Superseded);
            };

            let end = compute_expires_at(closed, expiry);
            let session_ended = end.is_some_and(|e| e <= now);

            // If > 64 final cursors and session remains persisted, pre-flush excess chunks first.
            let inline_cursors = if !session_ended && cursors.len() > MAX_CLOSE_INLINE_CURSORS {
                let split = cursors.len() - MAX_CLOSE_INLINE_CURSORS;
                let ok = self
                    .sessions
                    .upsert_cursors_monotonic(
                        client_id,
                        expected.generation,
                        cur_rev,
                        &cursors[..split],
                        closed,
                    )
                    .await?;
                if !ok {
                    return Ok(DisconnectOutcome::Superseded);
                }
                &cursors[split..]
            } else if session_ended {
                &[]
            } else {
                cursors
            };

            let mut attached_next = None;
            let mut ready_will_id = None;
            let resolved_will = if let Some((aw, will_rev)) = attached_will {
                let due = deadline(closed, aw.delay_secs, end);
                let action = on_close(decision, due, now);
                if let Decision::Wait(due_ms) = action {
                    attached_next = Some(AttachedWill {
                        will_id: aw.will_id,
                        delay_secs: aw.delay_secs,
                        closed_at_ms: Some(closed),
                        due_at_ms: Some(due_ms),
                    });
                }
                if matches!(action, Decision::Release(_)) {
                    ready_will_id = Some(aw.will_id);
                }
                let next_dec = will_decision_from_action(
                    action,
                    expected.generation,
                    expected.session_epoch,
                    aw.delay_secs,
                    closed,
                );
                Some((aw.will_id, will_rev, next_dec))
            } else {
                None
            };

            let mut ops = Vec::with_capacity(2 + inline_cursors.len());
            let disconnected_root = if session_ended {
                ops.push(
                    Mutation::delete(root_key(table, client_id)).when(Condition::Revision(cur_rev)),
                );
                let marker = PurgeMarker {
                    generation: expected.generation,
                    created_at_ms: now,
                };
                ops.push(
                    Mutation::put(
                        purge_marker_key(table, client_id, expected.generation),
                        marker.encode()?,
                    )
                    .when(Condition::Absent),
                );
                None
            } else {
                let next_root = SessionRoot {
                    generation: expected.generation,
                    session_epoch: expected.session_epoch,
                    broker_id: expected.broker_id,
                    incarnation_id: expected.incarnation_id,
                    conn_id: expected.conn_id,
                    connected: false,
                    expiry_secs: expiry,
                    disconnected_at_ms: closed,
                    expires_at_ms: end,
                    active_will: attached_next,
                };
                ops.push(
                    Mutation::put(root_key(table, client_id), next_root.encode()?)
                        .when(Condition::Revision(cur_rev)),
                );
                if !inline_cursors.is_empty() {
                    let ckeys: Vec<_> = inline_cursors
                        .iter()
                        .map(|&(sid, _)| cursor_key(table, client_id, expected.generation, sid))
                        .collect();
                    let existing = self.sessions.client()?.multi_get(&ckeys).await?;
                    for ((&(_, off), key), cur) in inline_cursors.iter().zip(ckeys).zip(existing) {
                        match cur {
                            Some(rec) => {
                                let parsed = CursorRecord::decode(rec.value)?;
                                if off <= parsed.ack_offset {
                                    continue;
                                }
                                let val = CursorRecord {
                                    ack_offset: off,
                                    updated_at_ms: closed,
                                }
                                .encode();
                                ops.push(
                                    Mutation::put(key, val).when(Condition::Revision(rec.revision)),
                                );
                            }
                            None => {
                                let val = CursorRecord {
                                    ack_offset: off,
                                    updated_at_ms: closed,
                                }
                                .encode();
                                ops.push(Mutation::put(key, val).when(Condition::Absent));
                            }
                        }
                    }
                }
                Some(next_root)
            };

            if let Some((will_id, will_rev, next_dec)) = resolved_will {
                ops.push(
                    Mutation::put(
                        will_decision_key(table, client_id, will_id),
                        next_dec.encode(will_id)?,
                    )
                    .when(Condition::Revision(will_rev)),
                );
            }

            let close_rev = match self
                .sessions
                .write_with_idempotent_retry(Uuid::new_v4(), &ops)
                .await
            {
                Ok(rev) => rev,
                Err(KvError::Conflict { index: 0, .. }) => {
                    return Ok(DisconnectOutcome::Superseded);
                }
                Err(KvError::Conflict { .. }) if attempt + 1 < MAX_TXN_RETRIES => {
                    if let Some(m) = &self.metrics {
                        m.mqtt_session_cas_conflicts_total
                            .fetch_add(1, Ordering::Relaxed);
                    }
                    continue;
                }
                Err(e) => return Err(e.into()),
            };

            // Project forward to SQL discovery indexes.
            if let Some(next_root) = &disconnected_root {
                self.reconcile_session_index_from_kv(client_id, next_root, close_rev)
                    .await?;
            } else {
                self.delete_session_index_up_to(client_id, close_rev)
                    .await?;
                self.enqueue_purge_work(client_id, expected.generation, now, now)
                    .await?;
            }
            if let Some((will_id, _, next_dec)) = resolved_will {
                self.sync_will_work_from_decision(client_id, will_id, next_dec, close_rev, now)
                    .await?;
            }
            return Ok(DisconnectOutcome::Updated { ready_will_id });
        }

        unreachable!("last close attempt always returns")
    }

    pub async fn promote_waiting_will(&self, work: &WillWork) -> Result<bool, BrokerError> {
        if work.state != WorkState::Waiting {
            return Ok(false);
        }
        let table = self.sessions.table();
        let now = read_sql_now(&self.pool).await?;

        let Some((will_dec, will_rev)) = self
            .sessions
            .get_will_decision(&work.client_id, work.will_id)
            .await?
        else {
            return Ok(false);
        };
        let (generation, session_epoch, closed_at_ms, due) = match will_dec {
            WillDecision::Waiting {
                generation,
                session_epoch,
                closed_at_ms,
                due_at_ms,
                ..
            } => (generation, session_epoch, closed_at_ms, due_at_ms),
            other => {
                // KV already moved past Waiting (e.g. Ready/Cancelled after crash before SQL sync).
                self.sync_will_work_from_decision(
                    &work.client_id,
                    work.will_id,
                    other,
                    will_rev,
                    now,
                )
                .await?;
                return Ok(matches!(other, WillDecision::Ready { .. }));
            }
        };
        if due > now {
            return Ok(false);
        }

        let Some((root, root_rev)) = self.sessions.get_root(&work.client_id).await? else {
            return Ok(false);
        };
        if root.connected
            || root.active_will.map(|w| w.will_id) != Some(work.will_id)
            || root.session_epoch != session_epoch
            || root.generation != generation
        {
            return Ok(false);
        }

        let mut next_root = root.clone();
        next_root.active_will = None;
        let ready = WillDecision::Ready {
            generation,
            session_epoch,
            closed_at_ms,
            due_at_ms: due,
        };
        let ops = [
            Mutation::put(root_key(table, &work.client_id), next_root.encode()?)
                .when(Condition::Revision(root_rev)),
            Mutation::put(
                will_decision_key(table, &work.client_id, work.will_id),
                ready.encode(work.will_id)?,
            )
            .when(Condition::Revision(will_rev)),
        ];
        let commit_rev = match self
            .sessions
            .write_with_idempotent_retry(Uuid::new_v4(), &ops)
            .await
        {
            Ok(rev) => rev,
            Err(KvError::Conflict { .. }) => return Ok(false),
            Err(e) => return Err(e.into()),
        };

        self.reconcile_session_index_from_kv(&work.client_id, &next_root, commit_rev)
            .await?;
        self.sync_will_work_from_decision(&work.client_id, work.will_id, ready, commit_rev, now)
            .await?;
        Ok(true)
    }

    pub async fn expire_session(
        &self,
        client_id: &str,
        expected: &SessionLease,
    ) -> Result<Option<Uuid>, BrokerError> {
        if expected.connected {
            return Ok(None);
        }
        let table = self.sessions.table();
        let now = read_sql_now(&self.pool).await?;

        let Some((root, cur_rev)) = self.sessions.get_root(client_id).await? else {
            let _ = self
                .delete_session_index_up_to(client_id, expected.root_revision)
                .await;
            return Ok(None);
        };
        if root.connected || cur_rev != expected.root_revision {
            if cur_rev > expected.root_revision {
                let _ = self
                    .reconcile_session_index_from_kv(client_id, &root, cur_rev)
                    .await;
            }
            return Ok(None);
        }
        let Some(end) = root.expires_at_ms.filter(|e| *e <= now) else {
            return Ok(None);
        };

        let mut ops = Vec::with_capacity(3);
        ops.push(Mutation::delete(root_key(table, client_id)).when(Condition::Revision(cur_rev)));
        let marker = PurgeMarker {
            generation: root.generation,
            created_at_ms: now,
        };
        ops.push(
            Mutation::put(
                purge_marker_key(table, client_id, root.generation),
                marker.encode()?,
            )
            .when(Condition::Absent),
        );

        let mut released_will = None;
        if let Some(aw) = &root.active_will
            && let Some((_wd, will_rev)) = self
                .sessions
                .get_will_decision(client_id, aw.will_id)
                .await?
        {
            let due = aw.due_at_ms.unwrap_or(end).min(end);
            let ready = WillDecision::Ready {
                generation: root.generation,
                session_epoch: root.session_epoch,
                closed_at_ms: root.disconnected_at_ms,
                due_at_ms: due,
            };
            ops.push(
                Mutation::put(
                    will_decision_key(table, client_id, aw.will_id),
                    ready.encode(aw.will_id)?,
                )
                .when(Condition::Revision(will_rev)),
            );
            released_will = Some((aw.will_id, ready));
        }

        let commit_rev = match self
            .sessions
            .write_with_idempotent_retry(Uuid::new_v4(), &ops)
            .await
        {
            Ok(rev) => rev,
            Err(KvError::Conflict { .. }) => return Ok(None),
            Err(e) => return Err(e.into()),
        };

        self.delete_session_index_up_to(client_id, commit_rev)
            .await?;
        self.enqueue_purge_work(client_id, root.generation, now, now)
            .await?;
        if let Some((will_id, ready)) = released_will {
            self.sync_will_work_from_decision(client_id, will_id, ready, commit_rev, now)
                .await?;
            return Ok(Some(will_id));
        }
        Ok(None)
    }

    pub async fn list_expired_sessions(
        &self,
        now_ms: u64,
        after: Option<(u64, &str)>,
        limit: u32,
    ) -> Result<Vec<(String, SessionLease)>, BrokerError> {
        let (expiry, client_id) = after.unwrap_or_default();
        sqlx::query(
            "SELECT client_id, kv_revision, generation, session_epoch, broker_id, incarnation_id, \
                    conn_id, connected, expires_at_ms, active_will_id \
             FROM broker_mqtt_session_index \
             WHERE connected = 0 AND expires_at_ms <= ? AND \
                   (expires_at_ms > ? OR (expires_at_ms = ? AND client_id > ?)) \
             ORDER BY expires_at_ms, client_id LIMIT ?",
        )
        .bind(now_ms)
        .bind(expiry)
        .bind(expiry)
        .bind(client_id.as_bytes())
        .bind(limit)
        .fetch_all(&self.pool)
        .await
        .context(DatabaseSnafu {
            message: "page expired MQTT session index",
        })?
        .iter()
        .map(session_index_entry)
        .collect()
    }

    /// Discover connected owners from BOTH `broker_mqtt_session_index (connected = 1)` AND
    /// `broker_mqtt_will_work (Staging)` so crashed-after-KV-commit Will-bearing connects are
    /// discovered immediately on broker death without waiting 30 s.
    pub async fn list_connected_owners(
        &self,
        after: Option<(i32, u64)>,
        limit: u32,
    ) -> Result<Vec<(i32, u64)>, BrokerError> {
        let (broker, incarnation) = after.unwrap_or((i32::MIN, 0));
        sqlx::query_as(
            "SELECT broker_id, incarnation_id FROM ( \
                SELECT DISTINCT broker_id, incarnation_id FROM broker_mqtt_session_index \
                WHERE connected = 1 \
                UNION \
                SELECT DISTINCT owner_broker_id AS broker_id, owner_incarnation_id AS incarnation_id \
                FROM broker_mqtt_will_work \
                WHERE state = 0 AND owner_broker_id IS NOT NULL AND owner_incarnation_id IS NOT NULL \
             ) owners \
             WHERE (broker_id > ? OR (broker_id = ? AND incarnation_id > ?)) \
             ORDER BY broker_id, incarnation_id LIMIT ?",
        )
        .bind(broker)
        .bind(broker)
        .bind(incarnation)
        .bind(limit)
        .fetch_all(&self.pool)
        .await
        .context(DatabaseSnafu {
            message: "page connected MQTT owners",
        })
    }

    pub async fn list_connected_sessions_by_broker(
        &self,
        broker_id: i32,
        incarnation_id: u64,
        after: Option<&str>,
        limit: u32,
    ) -> Result<Vec<(String, SessionLease)>, BrokerError> {
        sqlx::query(
            "SELECT client_id, kv_revision, generation, session_epoch, broker_id, incarnation_id, \
                    conn_id, connected, expires_at_ms, active_will_id \
             FROM broker_mqtt_session_index \
             WHERE connected = 1 AND broker_id = ? AND incarnation_id = ? AND client_id > ? \
             ORDER BY client_id LIMIT ?",
        )
        .bind(broker_id)
        .bind(incarnation_id)
        .bind(after.unwrap_or_default().as_bytes())
        .bind(limit)
        .fetch_all(&self.pool)
        .await
        .context(DatabaseSnafu {
            message: "page MQTT owner session index",
        })?
        .iter()
        .map(session_index_entry)
        .collect()
    }
}

fn session_index_entry(row: &MySqlRow) -> Result<(String, SessionLease), BrokerError> {
    let id: Vec<u8> = row.try_get("client_id").context(DatabaseSnafu {
        message: "decode MQTT client ID",
    })?;
    let client_id = String::from_utf8(id).map_err(|_| {
        InternalSnafu {
            message: "invalid MQTT client ID in session index",
        }
        .build()
    })?;
    let gen_raw: Vec<u8> = row.try_get("generation").context(DatabaseSnafu {
        message: "decode session index generation",
    })?;
    let generation = Uuid::from_slice(&gen_raw).map_err(|_| {
        InternalSnafu {
            message: "invalid generation UUID in session index",
        }
        .build()
    })?;
    let active_will_raw: Option<Vec<u8>> =
        row.try_get("active_will_id").context(DatabaseSnafu {
            message: "decode session index active_will_id",
        })?;
    let active_will_id = active_will_raw
        .map(|b| {
            Uuid::from_slice(&b).map_err(|_| {
                InternalSnafu {
                    message: "invalid active_will_id UUID in session index",
                }
                .build()
            })
        })
        .transpose()?;
    let connected_raw: i8 = row.try_get("connected").context(DatabaseSnafu {
        message: "decode session index connected",
    })?;
    Ok((
        client_id,
        SessionLease {
            generation,
            root_revision: row.try_get("kv_revision").context(DatabaseSnafu {
                message: "decode session index kv_revision",
            })?,
            session_epoch: row.try_get("session_epoch").context(DatabaseSnafu {
                message: "decode session index session_epoch",
            })?,
            broker_id: row.try_get("broker_id").context(DatabaseSnafu {
                message: "decode session index broker_id",
            })?,
            incarnation_id: row.try_get("incarnation_id").context(DatabaseSnafu {
                message: "decode session index incarnation_id",
            })?,
            conn_id: row.try_get("conn_id").context(DatabaseSnafu {
                message: "decode session index conn_id",
            })?,
            connected: connected_raw != 0,
            expiry_secs: 0,
            disconnected_at_ms: 0,
            expires_at_ms: row.try_get("expires_at_ms").context(DatabaseSnafu {
                message: "decode session index expires_at_ms",
            })?,
            active_will_id,
        },
    ))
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

    async fn mem_sessions() -> Arc<SessionStore> {
        let db = Db::builder("sessions-tests", Arc::new(InMemory::new()))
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

    #[test]
    fn local_close_cannot_backdate_past_confirmed_death_when_reply_is_slow() {
        let observed = Instant::now();
        let clock = ClockSample {
            sent: observed + Duration::from_millis(100),
            db_ms: 1_100,
            received: observed + Duration::from_millis(200),
        };
        assert_eq!(clock.observation_ms(observed), 900..=1_000);
        let close = PendingClose {
            client_id: "c".into(),
            lease: SessionLease {
                generation: Uuid::new_v4(),
                root_revision: 1,
                session_epoch: 1,
                broker_id: 1,
                incarnation_id: 2,
                conn_id: 3,
                connected: true,
                expiry_secs: 60,
                disconnected_at_ms: 0,
                expires_at_ms: None,
                active_will_id: None,
            },
            observed,
            expiry_secs: 0,
            decision: CloseDecision::Cancel,
            cursors: vec![(StreamId(1), 5)],
        };
        let after_death = Close::Local(&close)
            .effective(&clock, Some(950), 60)
            .unwrap();
        assert_eq!(after_death.closed, 950);
        assert_eq!(after_death.expiry, 60);
        assert_eq!(after_death.decision, CloseDecision::Trigger);
        assert!(after_death.cursors.is_empty());

        let before_death = Close::Local(&close)
            .effective(&clock, Some(1_001), 60)
            .unwrap();
        assert_eq!(before_death.closed, 1_000);
        assert_eq!(before_death.expiry, 0);
        assert_eq!(before_death.decision, CloseDecision::Cancel);
        assert_eq!(before_death.cursors, close.cursors.as_slice());
    }

    #[test]
    fn takeover_before_recovery_uses_confirmed_death_for_both_clocks() {
        for (expiry, delay, present, expected) in [
            (30, 5, true, Decision::Release(6_000)),
            (5, 30, false, Decision::Release(6_000)),
            (30, 30, true, Decision::Cancel),
        ] {
            let mut old = SessionLease {
                generation: Uuid::new_v4(),
                root_revision: 1,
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
        let store = MqttStateStore::new(&metadata, mem_sessions().await);
        let client = Uuid::new_v4().to_string();
        let id = Uuid::new_v4();
        store.reserve_will(&client, id, 60).await.unwrap();
        let old = store
            .acquire_session_lease(&client, 1, 10, 1, true, 60, Some(id))
            .await
            .unwrap();
        let close = PendingClose {
            client_id: client.clone(),
            lease: old.lease.clone(),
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
        assert_eq!(
            store
                .list_cursors(&client, old.generation)
                .await
                .unwrap()
                .get(&StreamId(1))
                .copied(),
            Some(100)
        );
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
        assert_ne!(new.generation, close.lease.generation);
        assert_ne!(new.root_revision, close.lease.root_revision);
        assert_eq!(
            store.disconnect_session(&close).await.unwrap(),
            DisconnectOutcome::Superseded
        );
        assert!(!store.promote_waiting_will(&waiting).await.unwrap());
        assert_eq!(
            store.load_session(&client).await.unwrap(),
            Some(new.lease.clone())
        );
        assert!(
            store
                .list_cursors(&client, new.generation)
                .await
                .unwrap()
                .is_empty()
        );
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
