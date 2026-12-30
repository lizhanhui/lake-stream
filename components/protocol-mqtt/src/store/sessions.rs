//! Authoritative KV session lease and Will lifecycle transitions (`NS_SESSION = 4`),
//! paired with monotonic revision-fenced KV discovery indexes (`NS_INDEX = 6`) — zero SQL.

use std::ops::RangeInclusive;
use std::sync::atomic::Ordering;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use broker_core::errors::{BrokerError, InternalSnafu};
use broker_kv::{Condition, Error as KvError, Mutation};
use common::types::StreamId;
use uuid::Uuid;

use super::decisions::{
    CloseDecision, Decision, compute_expires_at, deadline, on_close, on_takeover, resumable,
};
use super::{MAX_TXN_RETRIES, MqttStateStore, SessionLease, SessionLeaseRequest, take_failpoint};
use crate::session_store::{
    AttachedWill, CursorRecord, MAX_CLOSE_INLINE_CURSORS, PurgeMarker, SessionRoot, WillDecision,
    cursor_key, purge_marker_key, root_key, will_decision_key,
};
use crate::will::{WillWork, WorkState};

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
    pub cancelled_will: bool,
    pub purge_generation: Option<Uuid>,
    pub(crate) lease: SessionLease,
}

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
    Updated {
        ready_will_id: Option<Uuid>,
        purge_enqueued: bool,
        cleanup_will: bool,
        waiting_due_at_ms: Option<u64>,
        session_expires_at_ms: Option<u64>,
    },
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct OrphanRecoveryOutcome {
    pub ready_will_id: Option<Uuid>,
    pub purge_enqueued: bool,
    pub waiting_due_at_ms: Option<u64>,
    pub session_expires_at_ms: Option<u64>,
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
    pub(crate) async fn cluster_now_ms(&self) -> Result<u64, BrokerError> {
        match &self.registry {
            Some(reg) => reg.now_ms().await,
            None => Ok(unix_now_ms()),
        }
    }

    async fn owner_death_and_clock(
        &self,
        broker_id: i32,
        incarnation_id: u64,
    ) -> Result<(Option<u64>, ClockSample), BrokerError> {
        let sent = Instant::now();
        let (death, db_ms) = match &self.registry {
            Some(reg) => {
                reg.owner_death_and_now_ms(broker_id, incarnation_id)
                    .await?
            }
            None => (None, unix_now_ms()),
        };
        let received = Instant::now();
        Ok((
            death,
            ClockSample {
                sent,
                db_ms,
                received,
            },
        ))
    }

    /// Load the authoritative session lease from KV `NS_SESSION = 4` (`b"s"`).
    pub async fn load_session(&self, client_id: &str) -> Result<Option<SessionLease>, BrokerError> {
        let Some((root, rev)) = self.sessions.get_root(client_id).await? else {
            return Ok(None);
        };
        Ok(Some(SessionLease::from_kv(root, rev)))
    }

    pub async fn acquire_session_lease(
        &self,
        req: SessionLeaseRequest<'_>,
    ) -> Result<LeaseAcquireOutcome, BrokerError> {
        let SessionLeaseRequest {
            client_id,
            broker_id,
            incarnation_id,
            conn_id,
            clean_start,
            session_expiry_secs,
            staged_will_id,
        } = req;
        let staged = match staged_will_id {
            Some(id) => {
                let delay_secs = self
                    .load_will_work(client_id, id)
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
                    let (d, clock) = self
                        .owner_death_and_clock(root.broker_id, root.incarnation_id)
                        .await?;
                    (d, clock.db_ms)
                }
                Some(_) => (None, self.cluster_now_ms().await?),
                None if staged.is_some() => (None, self.cluster_now_ms().await?),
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
            let cancelled_will = resolved_old_will
                .is_some_and(|(_, dec)| matches!(dec, WillDecision::Cancelled { .. }));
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
                cancelled_will,
                purge_generation,
                lease,
            };

            // Pre-CONNACK KV discovery index sync & broker-liveness barrier.
            let expect_absent = old_kv.is_none();
            let sync_result = async {
                let synced = self
                    .indexes
                    .sync_session_index_with_hint(client_id, &new_root, commit_rev, expect_absent)
                    .await?;
                if self.socket.is_some() {
                    if !synced {
                        return InternalSnafu {
                            message: "superseded MQTT session lease during index sync",
                        }
                        .fail();
                    }
                    if let Some(reg) = &self.registry
                        && !reg
                            .is_incarnation_alive(socket.broker_id, socket.incarnation_id)
                            .await?
                    {
                        return InternalSnafu {
                            message: "fenced MQTT broker incarnation",
                        }
                        .fail();
                    }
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

    pub(crate) async fn reconcile_session_index_from_kv(
        &self,
        client_id: &str,
        root: &SessionRoot,
        kv_revision: u64,
    ) -> Result<(), BrokerError> {
        let _ = self
            .indexes
            .sync_session_index(client_id, root, kv_revision)
            .await?;
        Ok(())
    }

    pub(crate) async fn reconcile_session_index_if_stale(
        &self,
        client_id: &str,
        root: &SessionRoot,
        kv_revision: u64,
    ) -> Result<bool, BrokerError> {
        self.indexes
            .sync_session_index_if_stale(client_id, root, kv_revision)
            .await
    }

    pub(crate) async fn delete_session_index_up_to(
        &self,
        client_id: &str,
        kv_revision: u64,
    ) -> Result<(), BrokerError> {
        self.indexes
            .delete_session_index_up_to(client_id, kv_revision)
            .await
    }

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
            DisconnectOutcome::Updated {
                ready_will_id,
                purge_enqueued,
                waiting_due_at_ms,
                session_expires_at_ms,
                ..
            } => Ok(Some(OrphanRecoveryOutcome {
                ready_will_id,
                purge_enqueued,
                waiting_due_at_ms,
                session_expires_at_ms,
            })),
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
                let _ = self
                    .delete_session_index_up_to(client_id, expected.root_revision)
                    .await;
                self.indexes
                    .delete_owner_session_pointer(
                        expected.broker_id,
                        expected.incarnation_id,
                        client_id,
                    )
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
                        .reconcile_session_index_if_stale(client_id, &root, cur_rev)
                        .await;
                }
                if !root.connected
                    || root.broker_id != expected.broker_id
                    || root.incarnation_id != expected.incarnation_id
                {
                    self.indexes
                        .delete_owner_session_pointer(
                            expected.broker_id,
                            expected.incarnation_id,
                            client_id,
                        )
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

            let (death, clock) = self
                .owner_death_and_clock(expected.broker_id, expected.incarnation_id)
                .await?;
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

            let purge_enqueued = disconnected_root.is_none();
            let session_expires_at_ms = disconnected_root.as_ref().and_then(|r| r.expires_at_ms);
            if let Some(next_root) = &disconnected_root {
                self.reconcile_session_index_from_kv(client_id, next_root, close_rev)
                    .await?;
            } else {
                self.delete_session_index_up_to(client_id, close_rev)
                    .await?;
                self.enqueue_purge_work(client_id, expected.generation, now, now)
                    .await?;
            }
            let mut cleanup_will = false;
            let mut waiting_due_at_ms = None;
            if let Some((will_id, _, next_dec)) = resolved_will {
                match next_dec {
                    WillDecision::Cancelled { .. } | WillDecision::Aborted { .. } => {
                        cleanup_will = true;
                    }
                    WillDecision::Waiting { due_at_ms, .. } => {
                        waiting_due_at_ms = Some(due_at_ms);
                    }
                    WillDecision::Armed { .. } | WillDecision::Ready { .. } => {}
                }
                self.sync_will_work_from_decision(client_id, will_id, next_dec, close_rev, now)
                    .await?;
            }
            return Ok(DisconnectOutcome::Updated {
                ready_will_id,
                purge_enqueued,
                cleanup_will,
                waiting_due_at_ms,
                session_expires_at_ms,
            });
        }

        unreachable!("last close attempt always returns")
    }

    pub async fn promote_waiting_will(&self, work: &WillWork) -> Result<bool, BrokerError> {
        if work.state != WorkState::Waiting {
            return Ok(false);
        }
        let table = self.sessions.table();
        let now = self.cluster_now_ms().await?;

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
                self.sync_will_work_from_decision(
                    &work.client_id,
                    work.will_id,
                    other,
                    will_rev,
                    now,
                )
                .await?;
                return Ok(false);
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
        let now = self.cluster_now_ms().await?;

        let Some((root, cur_rev)) = self.sessions.get_root(client_id).await? else {
            let _ = self
                .delete_session_index_up_to(client_id, expected.root_revision)
                .await;
            if let Some(exp) = expected.expires_at_ms {
                self.indexes.delete_expiry_pointer(exp, client_id).await;
            }
            return Ok(None);
        };
        if root.connected || cur_rev != expected.root_revision {
            if cur_rev > expected.root_revision {
                let _ = self
                    .reconcile_session_index_from_kv(client_id, &root, cur_rev)
                    .await;
            }
            if let Some(exp) = expected.expires_at_ms
                && (root.connected || root.expires_at_ms != Some(exp))
            {
                self.indexes.delete_expiry_pointer(exp, client_id).await;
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

    pub async fn list_expired_sessions_in_shard(
        &self,
        shard: u8,
        now_ms: u64,
        after: Option<(u64, &str)>,
        limit: u32,
    ) -> Result<Vec<(String, SessionLease)>, BrokerError> {
        self.indexes
            .list_expired_sessions_in_shard(shard, now_ms, after, limit)
            .await
    }

    pub async fn list_expired_sessions(
        &self,
        now_ms: u64,
        after: Option<(u64, &str)>,
        limit: u32,
    ) -> Result<Vec<(String, SessionLease)>, BrokerError> {
        self.indexes
            .list_expired_sessions(now_ms, after, limit)
            .await
    }

    pub async fn list_connected_owners(
        &self,
        after: Option<(i32, u64)>,
        limit: u32,
    ) -> Result<Vec<(i32, u64)>, BrokerError> {
        self.indexes.list_connected_owners(after, limit).await
    }

    pub async fn list_connected_sessions_by_broker_in_shard(
        &self,
        shard: u8,
        broker_id: i32,
        incarnation_id: u64,
        after: Option<&str>,
        limit: u32,
    ) -> Result<Vec<(String, SessionLease)>, BrokerError> {
        self.indexes
            .list_connected_sessions_by_broker_in_shard(
                shard,
                broker_id,
                incarnation_id,
                after,
                limit,
            )
            .await
    }

    pub async fn list_connected_sessions_by_broker(
        &self,
        broker_id: i32,
        incarnation_id: u64,
        after: Option<&str>,
        limit: u32,
    ) -> Result<Vec<(String, SessionLease)>, BrokerError> {
        self.indexes
            .list_connected_sessions_by_broker(broker_id, incarnation_id, after, limit)
            .await
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::index_store::IndexStore;
    use crate::session_store::SessionStore;
    use broker_kv::{PartitionClient, PartitionId, RangePartition, TableId};
    use object_store::memory::InMemory;
    use partition_server::PartitionStore;
    use slatedb_wal::slatedb::{Db, config::Settings};
    use std::sync::Arc;

    async fn mem_store() -> MqttStateStore {
        let db = Db::builder("sessions-kv-tests", Arc::new(InMemory::new()))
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
        let client = PartitionClient::local(ps);
        MqttStateStore::new(
            SessionStore::new(client.clone(), TableId(1)),
            IndexStore::new(client, TableId(1)),
        )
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
    async fn stale_closes_and_timers_cannot_touch_a_recreated_epoch_in_kv() {
        let store = mem_store().await;
        let client = Uuid::new_v4().to_string();
        let id = Uuid::new_v4();
        store.reserve_will(&client, id, 60).await.unwrap();
        let old = store
            .acquire_session_lease(SessionLeaseRequest {
                client_id: &client,
                broker_id: 1,
                incarnation_id: 10,
                conn_id: 1,
                clean_start: true,
                session_expiry_secs: 60,
                staged_will_id: Some(id),
            })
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
        assert!(matches!(
            store.disconnect_session(&close).await.unwrap(),
            DisconnectOutcome::Updated {
                ready_will_id: None,
                purge_enqueued: false,
                cleanup_will: false,
                waiting_due_at_ms: Some(_),
                session_expires_at_ms: Some(_),
            }
        ));
        let waiting = store.load_will_work(&client, id).await.unwrap().unwrap();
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

        let clean = store
            .acquire_session_lease(SessionLeaseRequest {
                client_id: &client,
                broker_id: 1,
                incarnation_id: 10,
                conn_id: 2,
                clean_start: true,
                session_expiry_secs: 0,
                staged_will_id: None,
            })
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
            .acquire_session_lease(SessionLeaseRequest {
                client_id: &client,
                broker_id: 1,
                incarnation_id: 10,
                conn_id: 3,
                clean_start: false,
                session_expiry_secs: 0,
                staged_will_id: None,
            })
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
        let ready = store.load_will_work(&client, id).await.unwrap().unwrap();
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
        let cleanup = store.load_will_work(&client, id).await.unwrap().unwrap();
        assert!(store.remove_will_work(&cleanup).await.unwrap());
    }
}
