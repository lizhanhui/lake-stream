mod membership;
mod offsets_and_admin;
mod persistence;
#[cfg(test)]
mod tests;
mod types;

use std::collections::HashMap;
use std::sync::Arc;
use std::time::{Duration, Instant};

use log::{error, info};
use parking_lot::Mutex;
use partition_client::BrokerClientError;
use partition_client::broker::{
    BrokerCaller, BrokerError as PmBrokerError, BrokerMutation, BrokerResult, GroupStateKind,
};
use tokio::sync::watch;
use tokio::task::JoinHandle;

use self::persistence::{
    deliver_join_completion, evict_group_if_token_matches, persist_group_snapshot_serialized,
    read_group_with_payloads, run_retired_group_upload_cleanup, sweep_groups,
};
pub use self::types::{
    DescribedGroup, DescribedGroupMember, ERR_FENCED_INSTANCE_ID, ERR_ILLEGAL_GENERATION,
    ERR_INCONSISTENT_GROUP_PROTOCOL, ERR_INVALID_GROUP_ID, ERR_INVALID_SESSION_TIMEOUT,
    ERR_MEMBER_ID_REQUIRED, ERR_NONE, ERR_NOT_COORDINATOR, ERR_REBALANCE_IN_PROGRESS,
    ERR_UNKNOWN_MEMBER_ID, ERR_UNKNOWN_SERVER_ERROR, ERR_UNKNOWN_TOPIC_OR_PARTITION, FetchedOffset,
    GroupState, JoinGroupInput, JoinGroupMemberView, JoinGroupOutput, JoinProtocol,
    LeaveMemberInput, LeaveMemberOutput, ListedGroup, OffsetCommitEntry, SyncGroupOutput,
};
use self::types::{GroupEntry, MemberState, PersistCursor, PersistLockMap};
use crate::catalog::TopicCatalog;
use crate::cluster::BrokerRegistry;
use crate::config::BrokerConfig;
use crate::errors::{BrokerError, MetadataSnafu, NotCoordinatorSnafu};
use crate::group_payload_store::GroupPayloadStore;
use crate::metadata::BrokerMetadataStore;

/// Stateless Classic Consumer Group Coordinator backed by PM authority + PS-KV member payload
/// offload, incarnation-fenced soft-affinity ownership (`KB-003`), claim-bound per-group
/// serialized snapshot persistence (`KBC-003`), and full member restoration.
pub struct GroupCoordinator {
    store: BrokerMetadataStore,
    payload_store: Arc<GroupPayloadStore>,
    registry: Arc<BrokerRegistry>,
    catalog: Arc<TopicCatalog>,
    config: BrokerConfig,
    groups: Arc<Mutex<HashMap<String, GroupEntry>>>,
    persist_locks: PersistLockMap,
    load_lock: tokio::sync::Mutex<()>,
    shutdown_tx: watch::Sender<bool>,
    sweeper_task: Mutex<Option<JoinHandle<()>>>,
}

impl GroupCoordinator {
    pub fn start(
        store: BrokerMetadataStore,
        payload_store: Arc<GroupPayloadStore>,
        registry: Arc<BrokerRegistry>,
        catalog: Arc<TopicCatalog>,
        config: BrokerConfig,
    ) -> Arc<Self> {
        let groups: Arc<Mutex<HashMap<String, GroupEntry>>> = Arc::new(Mutex::new(HashMap::new()));
        let persist_locks: PersistLockMap = Arc::new(Mutex::new(HashMap::new()));
        let (shutdown_tx, mut shutdown_rx) = watch::channel(false);

        let coord = Arc::new(Self {
            store: store.clone(),
            payload_store: payload_store.clone(),
            registry: registry.clone(),
            catalog,
            config,
            groups: groups.clone(),
            persist_locks: persist_locks.clone(),
            load_lock: tokio::sync::Mutex::new(()),
            shutdown_tx,
            sweeper_task: Mutex::new(None),
        });

        let bg_groups = groups;
        let bg_persist = persist_locks;
        let bg_store = store;
        let bg_payload = payload_store;
        let bg_registry = registry;
        let handle = tokio::spawn(async move {
            let mut ticker = tokio::time::interval(Duration::from_millis(50));
            ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
            let mut retire_tick = tokio::time::interval(Duration::from_secs(1));
            retire_tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
            loop {
                tokio::select! {
                    _ = ticker.tick() => {
                        let work = sweep_groups(&bg_groups, &bg_persist, &bg_registry);
                        for completion in work.join_completions {
                            deliver_join_completion(
                                &bg_store,
                                &bg_payload,
                                &bg_groups,
                                &bg_persist,
                                &bg_registry,
                                completion,
                            )
                            .await;
                        }
                        for snap in work.snapshots {
                            if let Err(e) = persist_group_snapshot_serialized(
                                &bg_persist,
                                &bg_groups,
                                &bg_store,
                                &bg_payload,
                                &bg_registry,
                                &snap,
                            )
                            .await
                            {
                                error!(
                                    "broker={} persist swept group '{}' failed (evicting stale in-memory state): {e}",
                                    bg_registry.local().broker_id,
                                    snap.group_id
                                );
                                evict_group_if_token_matches(
                                    &bg_groups,
                                    &bg_persist,
                                    &snap.group_id,
                                    snap.origin_token.as_ref(),
                                    ERR_NOT_COORDINATOR,
                                );
                            }
                        }
                    }
                    _ = retire_tick.tick() => {
                        run_retired_group_upload_cleanup(&bg_store, &bg_payload, &bg_registry).await;
                    }
                    _ = shutdown_rx.changed() => {
                        if *shutdown_rx.borrow() {
                            break;
                        }
                    }
                }
            }
        });
        *coord.sweeper_task.lock() = Some(handle);
        coord
    }

    pub async fn stop(&self) {
        let _ = self.shutdown_tx.send(true);
        let handle = self.sweeper_task.lock().take();
        if let Some(h) = handle {
            let _ = h.await;
        }
        let mut guard = self.groups.lock();
        for group in guard.values_mut() {
            group.fail_all_waiters(ERR_NOT_COORDINATOR);
        }
        guard.clear();
    }

    pub(super) fn evict_group_as_not_coordinator(&self, group_id: &str) {
        if let Some(mut g) = self.groups.lock().remove(group_id) {
            info!(
                "broker={} stepping down as coordinator for group '{}'",
                self.registry.local().broker_id,
                group_id
            );
            g.fail_all_waiters(ERR_NOT_COORDINATOR);
        }
        self.persist_locks.lock().remove(group_id);
    }

    pub(super) fn ensure_coordinator(&self, group_id: &str) -> Result<(), BrokerError> {
        if !self.registry.is_local_group_coordinator(group_id) {
            self.evict_group_as_not_coordinator(group_id);
            return NotCoordinatorSnafu {
                group_id: group_id.to_string(),
            }
            .fail();
        }
        Ok(())
    }

    /// Acquire fenced coordinator ownership in PM and hydrate `group_id` from one consistent version.
    pub(super) async fn ensure_group_loaded(&self, group_id: &str) -> Result<(), BrokerError> {
        if self.groups.lock().contains_key(group_id) {
            return Ok(());
        }
        let _load_guard = self.load_lock.lock().await;
        if self.groups.lock().contains_key(group_id) {
            return Ok(());
        }

        let peer = self.registry.local_peer();
        let mut acq = None;
        for _ in 0..3 {
            let kafka_epoch = self.registry.kafka_epoch();
            match self
                .store
                .client()
                .mutate(
                    BrokerCaller::Registered(peer),
                    BrokerMutation::AcquireGroup {
                        group_id: group_id.to_owned(),
                        kafka_epoch,
                        expected_claim_epoch: None,
                    },
                    None,
                )
                .await
            {
                Ok((BrokerResult::AcquireGroup(r), _)) => {
                    acq = Some(r);
                    break;
                }
                Err(BrokerClientError::Broker(PmBrokerError::Conflict { .. })) => {
                    let _ = self.registry.refresh_now().await;
                }
                Err(BrokerClientError::Broker(PmBrokerError::NotCoordinator)) => {
                    self.evict_group_as_not_coordinator(group_id);
                    return NotCoordinatorSnafu {
                        group_id: group_id.to_string(),
                    }
                    .fail();
                }
                Err(e) => return Err(e.into()),
                Ok(other) => {
                    return MetadataSnafu {
                        message: format!("unexpected AcquireGroup reply: {other:?}"),
                    }
                    .fail();
                }
            }
        }
        let acq = acq.ok_or_else(|| {
            NotCoordinatorSnafu {
                group_id: group_id.to_string(),
            }
            .build()
        })?;

        let hydrated = read_group_with_payloads(
            &self.store,
            &self.payload_store,
            group_id,
            Some(acq.group_version),
        )
        .await?;

        let entry = match hydrated {
            Some(snap) => {
                let hdr = snap.header;
                let state = match hdr.state {
                    GroupStateKind::Empty => GroupState::Empty,
                    GroupStateKind::PreparingRebalance => GroupState::PreparingRebalance,
                    GroupStateKind::CompletingRebalance => GroupState::CompletingRebalance,
                    GroupStateKind::Stable => GroupState::Stable,
                    GroupStateKind::Dead => GroupState::Dead,
                };
                let mut g =
                    GroupEntry::new(group_id.to_string(), hdr.generation_id, hdr.protocol_type);
                g.origin_token = Some(acq.token.clone());
                g.protocol_name = hdr.protocol_name.clone();
                g.leader_id = hdr.leader_id;

                let now = Instant::now();
                for hm in snap.members {
                    let m = hm.desc;
                    if let Some(ref inst) = m.group_instance_id {
                        g.static_members.insert(inst.clone(), m.member_id.clone());
                    }
                    let protocols = if hdr.protocol_name.is_empty() {
                        Vec::new()
                    } else {
                        vec![JoinProtocol {
                            name: hdr.protocol_name.clone(),
                            metadata: hm.subscription_meta.unwrap_or_default(),
                        }]
                    };
                    g.members.insert(
                        m.member_id.clone(),
                        MemberState {
                            member_id: m.member_id,
                            group_instance_id: m.group_instance_id,
                            client_id: m.client_id,
                            client_host: m.client_host,
                            session_timeout_ms: m.session_timeout_ms,
                            rebalance_timeout_ms: m.rebalance_timeout_ms,
                            protocols,
                            assignment: hm.assignment.unwrap_or_default(),
                            last_heartbeat: now,
                            awaiting_join: None,
                            awaiting_sync: None,
                        },
                    );
                }

                if g.members.is_empty() {
                    g.state = GroupState::Empty;
                } else if state == GroupState::Stable {
                    g.state = GroupState::Stable;
                } else {
                    g.enter_preparing_rebalance(None);
                }

                info!(
                    "broker={} hydrated group '{}' from PM+PS-KV (state={:?}, gen={}, ver={}, members={})",
                    self.registry.local().broker_id,
                    group_id,
                    g.state,
                    g.generation_id,
                    acq.group_version,
                    g.members.len()
                );
                g
            }
            None => {
                let mut g = GroupEntry::new(group_id.to_string(), 0, String::new());
                g.origin_token = Some(acq.token.clone());
                g
            }
        };

        self.persist_locks.lock().insert(
            group_id.to_string(),
            Arc::new(tokio::sync::Mutex::new(PersistCursor {
                state_version: 0,
                group_version: acq.group_version,
                offset_revision: acq.offset_revision,
                next_persist_seq: acq.highest_persist_seq,
                token: Some(acq.token),
            })),
        );
        self.groups
            .lock()
            .entry(group_id.to_string())
            .or_insert(entry);
        Ok(())
    }
}
