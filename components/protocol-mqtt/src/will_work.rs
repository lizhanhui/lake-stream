//! Durable Will discovery. The session transaction owns attachment and release;
//! these job-only operations never subsequently acquire a session lock.

use broker_core::errors::{BrokerError, DatabaseSnafu, InternalSnafu};
use snafu::ResultExt;
use sqlx::mysql::MySqlRow;
use sqlx::{MySqlConnection, Row};
use uuid::Uuid;

use crate::store::{MAX_CLIENT_ID_BYTES, MqttStateStore};

const STAGING_TIMEOUT_MS: u64 = 30_000;

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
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
}

/// The continuation refers to the last SQL index entry, not the last valid
/// job. A full page may contain no dispatchable jobs at all.
#[derive(Debug)]
pub struct WillWorkPage {
    pub rows: Vec<WillWork>,
    pub next: Option<(u64, Uuid)>,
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

/// Read after locking the session and work, not before a potentially slow lock wait.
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

    /// Commit before submitting the KV batch. An uncertain insert is safe to
    /// abandon: the reaper fences activation before removing either record.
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
        sqlx::query(
            "INSERT INTO broker_mqtt_will_work \
             (will_id, client_id, state, delay_secs, created_at_ms, next_wake_ms) \
             VALUES (?, ?, ?, ?, ?, ?)",
        )
        .bind(will_id.as_bytes().as_slice())
        .bind(client_id.as_bytes())
        .bind(WorkState::Staging as u8)
        .bind(delay_secs)
        .bind(now)
        .bind(now.saturating_add(STAGING_TIMEOUT_MS))
        .execute(self.pool())
        .await
        .context(DatabaseSnafu {
            message: "reserve MQTT Will",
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
    ) -> Result<Vec<WillWork>, BrokerError> {
        Ok(self
            .list_will_work_page(state, now_ms, after, limit)
            .await?
            .rows)
    }

    pub async fn list_will_work_page(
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
        // BINARY(16) and the non-NULL wake selected above are guaranteed
        // by the index query even when the rest of the job is malformed.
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

    /// Only the creator can abort an unactivated reservation. Never undo a
    /// concurrent activation, including one whose commit reply was lost.
    pub async fn abort_will(&self, will_id: Uuid) -> Result<bool, BrokerError> {
        let result = sqlx::query(
            "UPDATE broker_mqtt_will_work SET state = ?, next_wake_ms = ?, \
             work_version = work_version + 1 WHERE will_id = ? AND state = ?",
        )
        .bind(WorkState::Cleanup as u8)
        .bind(self.will_now_ms().await?)
        .bind(will_id.as_bytes().as_slice())
        .bind(WorkState::Staging as u8)
        .execute(self.pool())
        .await
        .context(DatabaseSnafu {
            message: "abort staged MQTT Will",
        })?;
        Ok(result.rows_affected() == 1)
    }

    pub async fn reap_will(&self, work: &WillWork, now_ms: u64) -> Result<bool, BrokerError> {
        if work.state != WorkState::Staging || work.next_wake_ms.is_none_or(|wake| wake > now_ms) {
            return Ok(false);
        }
        self.queue_will_cleanup(work, now_ms).await
    }

    /// Call only after observing a durable Done checkpoint.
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
        // Only detached work has a mutable wake hint. In particular, a
        // reschedule must never extend the deadline for activating Staging.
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

    /// Remove only after both KV rows are gone.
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
        .context(DatabaseSnafu { message: "remove cleaned MQTT Will" })?;
        Ok(result.rows_affected() == 1)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use broker_core::config::BrokerConfig;
    use broker_core::metadata::BrokerMetadataStore;

    #[tokio::test]
    #[ignore = "requires an isolated MYSQL_DATABASE"]
    async fn invalid_jobs_do_not_block_dispatch_on_this_or_the_next_page() {
        let metadata = BrokerMetadataStore::connect(&BrokerConfig::default().mysql_url(), 2)
            .await
            .unwrap();
        metadata.migrate().await.unwrap();
        let store = MqttStateStore::new(&metadata);
        let mut ids = [Uuid::new_v4(), Uuid::new_v4(), Uuid::new_v4()];
        ids.sort();
        // The first two Ready jobs lack a due time. All three share a wake.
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
            .list_will_work_page(WorkState::Ready, 2, None, 2)
            .await
            .unwrap();
        assert!(first.rows.is_empty());
        assert_eq!(first.next, Some((2, ids[1])));
        let second = store
            .list_will_work_page(WorkState::Ready, 2, first.next, 2)
            .await
            .unwrap();
        assert_eq!(second.rows.len(), 1);
        assert_eq!(second.rows[0].will_id, ids[2]);
        assert_eq!(second.next, None);
        let mixed = store
            .list_will_work_page(WorkState::Ready, 2, None, 4)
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
        let store = MqttStateStore::new(&metadata);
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
        assert!(due.contains(&work));
        let rest = store
            .list_will_work(WorkState::Staging, wake, Some((wake, id)), 256)
            .await
            .unwrap();
        assert!(!rest.contains(&work));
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
