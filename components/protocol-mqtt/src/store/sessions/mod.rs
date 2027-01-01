//! Authoritative KV session lease and Will lifecycle transitions (`NS_SESSION = 4`),
//! paired with monotonic revision-fenced KV discovery indexes (`NS_INDEX = 6`) — zero SQL.

mod lifecycle;
#[cfg(test)]
mod tests;

use std::ops::RangeInclusive;
use std::sync::atomic::Ordering;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use broker_core::errors::{BrokerError, InternalSnafu};
use common::types::StreamId;
use partition_client::{Condition, Error as KvError, Mutation};
use uuid::Uuid;

use super::decisions::{
    CloseDecision, Decision, compute_expires_at, deadline, on_takeover, resumable,
};
use super::{MAX_TXN_RETRIES, MqttStateStore, SessionLease, SessionLeaseRequest};
use crate::session_store::{
    AttachedWill, PurgeMarker, SessionRoot, WillDecision, purge_marker_key, root_key,
    will_decision_key,
};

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

    pub(super) fn apply_owner_death(&mut self, death_ms: u64, now: u64) {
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
pub(super) enum Close<'a> {
    Local(&'a PendingClose),
    Orphan,
}

pub(super) struct EffectiveClose<'a> {
    pub closed: u64,
    pub expiry: u32,
    pub decision: CloseDecision,
    pub cursors: &'a [(StreamId, u64)],
}

pub(super) struct ClockSample {
    pub sent: Instant,
    pub db_ms: u64,
    pub received: Instant,
}

impl ClockSample {
    pub(super) fn observation_ms(&self, observed: Instant) -> RangeInclusive<u64> {
        let estimate = |sample: Instant| {
            self.db_ms
                .saturating_sub(sample.saturating_duration_since(observed).as_millis() as u64)
        };
        estimate(self.received)..=estimate(self.sent)
    }
}

impl<'a> Close<'a> {
    pub(super) fn effective(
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

pub(super) fn will_decision_from_action(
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

    pub(super) async fn owner_death_and_clock(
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
                    return Err(partition_client::ConflictSnafu { index }.build().into());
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
                        return Err(partition_client::UnknownOutcomeSnafu.build().into());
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
}
