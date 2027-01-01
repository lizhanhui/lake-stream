use std::sync::atomic::Ordering;

use broker_core::errors::{BrokerError, InternalSnafu};
use partition_client::{Condition, Error as KvError, Mutation};
use uuid::Uuid;

use super::{
    Close, DisconnectOutcome, EffectiveClose, OrphanRecoveryOutcome, PendingClose,
    will_decision_from_action,
};
use crate::session_store::{
    AttachedWill, CursorRecord, MAX_CLOSE_INLINE_CURSORS, PurgeMarker, SessionRoot, WillDecision,
    cursor_key, purge_marker_key, root_key, will_decision_key,
};
use crate::store::decisions::{Decision, compute_expires_at, deadline, on_close};
use crate::store::{MAX_TXN_RETRIES, MqttStateStore, SessionLease, take_failpoint};
use crate::will::{WillWork, WorkState};

impl MqttStateStore {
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
