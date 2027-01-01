//! Durable KV discovery & wake-up queues (`NS_INDEX = 6`) for MQTT Wills and dead-generation
//! purges — zero direct SQL / MySQL queries.

use broker_core::errors::BrokerError;
use partition_client::{Condition, Error as KvError, Mutation};
use uuid::Uuid;

use crate::session_store::{WillDecision, will_decision_key};
use crate::store::MqttStateStore;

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

/// The continuation refers to the last index entry, not the last valid job.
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

impl MqttStateStore {
    pub async fn will_now_ms(&self) -> Result<u64, BrokerError> {
        self.cluster_now_ms().await
    }

    pub async fn reserve_will(
        &self,
        client_id: &str,
        will_id: Uuid,
        delay_secs: u32,
    ) -> Result<(), BrokerError> {
        let now = self.will_now_ms().await?;
        let owner_broker_id = self.socket.map(|s| s.broker_id);
        let owner_incarnation_id = self.socket.map(|s| s.incarnation_id);
        self.index_store()
            .reserve_will(
                client_id,
                will_id,
                delay_secs,
                now,
                owner_broker_id,
                owner_incarnation_id,
            )
            .await
    }

    pub(crate) async fn sync_will_work_from_decision(
        &self,
        client_id: &str,
        will_id: Uuid,
        decision: WillDecision,
        kv_revision: u64,
        now_ms: u64,
    ) -> Result<(), BrokerError> {
        self.index_store()
            .sync_will_work_from_decision(client_id, will_id, decision, kv_revision, now_ms)
            .await
    }

    pub async fn load_will_work(
        &self,
        client_id: &str,
        will_id: Uuid,
    ) -> Result<Option<WillWork>, BrokerError> {
        self.index_store().load_will_work(client_id, will_id).await
    }

    pub async fn list_will_work_in_shard(
        &self,
        shard: u8,
        state: WorkState,
        now_ms: u64,
        after: Option<(u64, Uuid)>,
        limit: u32,
    ) -> Result<WillWorkPage, BrokerError> {
        self.index_store()
            .list_will_work_in_shard(shard, state, now_ms, after, limit)
            .await
    }

    pub async fn list_will_work(
        &self,
        state: WorkState,
        now_ms: u64,
        after: Option<(u64, Uuid)>,
        limit: u32,
    ) -> Result<WillWorkPage, BrokerError> {
        self.index_store()
            .list_will_work(state, now_ms, after, limit)
            .await
    }

    pub async fn list_staging_wills_by_owner_in_shard(
        &self,
        shard: u8,
        broker_id: i32,
        incarnation_id: u64,
        limit: u32,
    ) -> Result<Vec<WillWork>, BrokerError> {
        self.index_store()
            .list_staging_wills_by_owner_in_shard(shard, broker_id, incarnation_id, limit)
            .await
    }

    pub async fn list_staging_wills_by_owner(
        &self,
        broker_id: i32,
        incarnation_id: u64,
        limit: u32,
    ) -> Result<Vec<WillWork>, BrokerError> {
        self.index_store()
            .list_staging_wills_by_owner(broker_id, incarnation_id, limit)
            .await
    }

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
        Ok(false)
    }

    pub async fn abort_will(&self, client_id: &str, will_id: Uuid) -> Result<bool, BrokerError> {
        let now = self.will_now_ms().await?;
        let Some(work) = self.load_will_work(client_id, will_id).await? else {
            return Ok(false);
        };
        if work.state != WorkState::Staging {
            return Ok(false);
        }
        self.fence_and_abort_will(&work.client_id, will_id, now)
            .await
    }

    pub async fn reap_will(&self, work: &WillWork, now_ms: u64) -> Result<bool, BrokerError> {
        if work.state != WorkState::Staging || work.next_wake_ms.is_none_or(|wake| wake > now_ms) {
            return Ok(false);
        }
        self.fence_and_abort_will(&work.client_id, work.will_id, now_ms)
            .await
    }

    pub async fn finish_will(&self, work: &WillWork) -> Result<bool, BrokerError> {
        if work.state != WorkState::Ready {
            return Ok(false);
        }
        self.index_store()
            .queue_will_cleanup(work, self.will_now_ms().await?)
            .await
    }

    pub async fn retry_will(
        &self,
        work: &WillWork,
        next_wake_ms: u64,
    ) -> Result<bool, BrokerError> {
        self.index_store().retry_will(work, next_wake_ms).await
    }

    pub async fn remove_will_work(&self, work: &WillWork) -> Result<bool, BrokerError> {
        self.index_store().remove_will_work(work).await
    }

    pub async fn enqueue_purge_work(
        &self,
        client_id: &str,
        generation: Uuid,
        created_at_ms: u64,
        next_wake_ms: u64,
    ) -> Result<(), BrokerError> {
        self.index_store()
            .enqueue_purge_work(client_id, generation, created_at_ms, next_wake_ms)
            .await
    }

    pub async fn list_due_purge_work_in_shard(
        &self,
        shard: u8,
        cutoff_ms: u64,
        after: Option<(u64, &str, Uuid)>,
        limit: u32,
    ) -> Result<Vec<PurgeWork>, BrokerError> {
        self.index_store()
            .list_due_purge_work_in_shard(shard, cutoff_ms, after, limit)
            .await
    }

    pub async fn list_due_purge_work(
        &self,
        cutoff_ms: u64,
        after: Option<(u64, &str, Uuid)>,
        limit: u32,
    ) -> Result<Vec<PurgeWork>, BrokerError> {
        self.index_store()
            .list_due_purge_work(cutoff_ms, after, limit)
            .await
    }

    pub async fn retry_purge_work(
        &self,
        client_id: &str,
        generation: Uuid,
        next_wake_ms: u64,
    ) -> Result<(), BrokerError> {
        self.index_store()
            .retry_purge_work(client_id, generation, next_wake_ms)
            .await
    }

    pub async fn remove_purge_work(
        &self,
        client_id: &str,
        generation: Uuid,
    ) -> Result<(), BrokerError> {
        self.index_store()
            .remove_purge_work(client_id, generation)
            .await
    }

    pub async fn count_purge_work(&self) -> Result<u64, BrokerError> {
        self.index_store().count_purge_work().await
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::index_store::IndexStore;
    use crate::session_store::SessionStore;
    use object_store::memory::InMemory;
    use partition_client::{PartitionClient, PartitionId, RangePartition, TableId};
    use partition_server::PartitionStore;
    use slatedb_wal::slatedb::{Db, config::Settings};
    use std::sync::Arc;
    use std::time::Duration;

    async fn mem_store() -> MqttStateStore {
        let db = Db::builder("will-work-kv-tests", Arc::new(InMemory::new()))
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
        let client = PartitionClient::direct(ps);
        MqttStateStore::new(
            SessionStore::new(client.clone(), TableId(1)),
            IndexStore::new(client, TableId(1)),
        )
    }

    #[tokio::test]
    async fn staging_timeout_and_cleanup_are_version_fenced_in_kv() {
        let store = mem_store().await;
        let id = Uuid::new_v4();
        store.reserve_will("test", id, 17).await.unwrap();
        assert!(store.reserve_will("test", id, 18).await.is_err());
        let work = store.load_will_work("test", id).await.unwrap().unwrap();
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
        assert!(!store.abort_will("test", id).await.unwrap());
        assert!(!store.retry_will(&work, wake + 1).await.unwrap());
        let cleanup = store.load_will_work("test", id).await.unwrap().unwrap();
        assert_eq!(cleanup.state, WorkState::Cleanup);
        assert!(store.retry_will(&cleanup, wake + 1).await.unwrap());
        assert!(!store.remove_will_work(&cleanup).await.unwrap());
        let updated = store.load_will_work("test", id).await.unwrap().unwrap();
        assert_eq!(updated.retry_count, 1);
        assert!(store.remove_will_work(&updated).await.unwrap());
        assert!(store.load_will_work("test", id).await.unwrap().is_none());
    }
}
