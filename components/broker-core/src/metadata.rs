//! Narrow typed facade over Partition Manager's [`BrokerMetadataClient`].
//!
//! Owns the client handle, local peer identity (bound upon registration), route-checkpoint
//! version tracking, and deterministic fault-injection hooks above transport. Contains no SQL,
//! pools, or migrations.

use std::sync::Arc;
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};

use parking_lot::RwLock;
use partition_client::broker::{
    BrokerCaller, BrokerError as PmBrokerError, BrokerMutation, BrokerQuery, BrokerResult,
    OrdinaryRouteChange, Peer, SharedRouteChange,
};
use partition_client::{BrokerClientError, BrokerMetadataClient, Managers};

use crate::errors::{BrokerError, FencedSnafu, InternalSnafu, MetadataSnafu};

/// Partition Manager-backed metadata store for the stateless `broker` tier.
#[derive(Clone)]
pub struct BrokerMetadataStore {
    client: BrokerMetadataClient,
    local_peer: Arc<RwLock<Option<Peer>>>,
    route_version: Arc<AtomicU64>,
    /// Deterministic test failpoint: remaining route-delta writes to fail.
    fail_next_route_writes: Arc<AtomicUsize>,
    /// Counter of injected route-delta failures (for regression assertions).
    route_write_failures_injected: Arc<AtomicUsize>,
}

impl BrokerMetadataStore {
    pub fn from_managers(managers: Managers) -> Self {
        Self::new(managers.broker_metadata())
    }

    pub fn new(client: BrokerMetadataClient) -> Self {
        Self {
            client,
            local_peer: Arc::new(RwLock::new(None)),
            route_version: Arc::new(AtomicU64::new(0)),
            fail_next_route_writes: Arc::new(AtomicUsize::new(0)),
            route_write_failures_injected: Arc::new(AtomicUsize::new(0)),
        }
    }

    pub fn client(&self) -> &BrokerMetadataClient {
        &self.client
    }

    pub fn set_local_peer(&self, peer: Peer) {
        *self.local_peer.write() = Some(peer);
        self.route_version.store(0, Ordering::Release);
    }

    pub fn local_peer(&self) -> Result<Peer, BrokerError> {
        self.local_peer.read().ok_or_else(|| FencedSnafu.build())
    }

    pub async fn query(&self, q: BrokerQuery) -> Result<BrokerResult, BrokerError> {
        self.client.query(q, None).await.map_err(BrokerError::from)
    }

    pub async fn mutate_registered(
        &self,
        op: BrokerMutation,
    ) -> Result<(BrokerResult, bool), BrokerError> {
        let peer = self.local_peer()?;
        self.client
            .mutate(BrokerCaller::Registered(peer), op, None)
            .await
            .map_err(BrokerError::from)
    }

    /// Arm a deterministic transient failure on the next `count` calls to
    /// [`Self::apply_broker_route_deltas`] (used by fault-injection regression tests).
    pub fn arm_fail_route_writes(&self, count: usize) {
        self.fail_next_route_writes.store(count, Ordering::Relaxed);
    }

    /// Number of route-delta failures injected via [`Self::arm_fail_route_writes`].
    pub fn route_write_failures_injected(&self) -> usize {
        self.route_write_failures_injected.load(Ordering::Relaxed)
    }

    /// List all persisted ordinary and shared subscription routes for `(broker_id, incarnation_id)`
    /// at one consistent per-incarnation `route_version`.
    pub async fn read_broker_routes(
        &self,
        broker_id: i32,
        incarnation_id: u64,
    ) -> Result<(u64, Vec<String>, Vec<(String, String, u32)>), BrokerError> {
        let peer = Peer {
            broker_id,
            incarnation_id,
        };
        for _ in 0..4 {
            let mut ordinary = Vec::new();
            let mut shared = Vec::new();
            let mut cursor = None;
            let mut read_version = 0u64;
            let mut stale = false;
            loop {
                match self
                    .client
                    .query(BrokerQuery::ReadRoutes { peer, cursor }, None)
                    .await
                {
                    Ok(BrokerResult::ReadRoutes(page)) => {
                        read_version = page.route_version;
                        ordinary.extend(page.ordinary);
                        shared.extend(
                            page.shared
                                .into_iter()
                                .map(|s| (s.share_group, s.filter, s.local_members)),
                        );
                        cursor = page.next;
                        if cursor.is_none() {
                            break;
                        }
                    }
                    Err(BrokerClientError::Broker(PmBrokerError::StaleCursor)) => {
                        stale = true;
                        break;
                    }
                    Err(e) => return Err(e.into()),
                    Ok(other) => {
                        return MetadataSnafu {
                            message: format!("unexpected ReadRoutes reply: {other:?}"),
                        }
                        .fail();
                    }
                }
            }
            if !stale {
                return Ok((read_version, ordinary, shared));
            }
        }
        MetadataSnafu {
            message: "ReadRoutes repeatedly hit StaleCursor under churn",
        }
        .fail()
    }

    /// List all persisted ordinary subscription route filters for `(broker_id, incarnation_id)`.
    pub async fn list_broker_routes(
        &self,
        broker_id: i32,
        incarnation_id: u64,
    ) -> Result<Vec<String>, BrokerError> {
        let (_, ordinary, _) = self.read_broker_routes(broker_id, incarnation_id).await?;
        Ok(ordinary)
    }

    /// List all persisted `$share` subscription weights for `(broker_id, incarnation_id)`.
    pub async fn list_broker_shared_routes(
        &self,
        broker_id: i32,
        incarnation_id: u64,
    ) -> Result<Vec<(String, String, u32)>, BrokerError> {
        let (_, _, shared) = self.read_broker_routes(broker_id, incarnation_id).await?;
        Ok(shared)
    }

    /// Persist `0 -> 1` / `1 -> 0` ordinary route deltas (and optional shared weights) atomically
    /// through PM using per-incarnation `base_route_version` CAS.
    pub async fn apply_broker_route_deltas(
        &self,
        broker_id: i32,
        incarnation_id: u64,
        added: &[String],
        removed: &[String],
    ) -> Result<(), BrokerError> {
        if added.is_empty() && removed.is_empty() {
            return Ok(());
        }
        let mut prev = self.fail_next_route_writes.load(Ordering::Relaxed);
        while prev > 0 {
            match self.fail_next_route_writes.compare_exchange_weak(
                prev,
                prev - 1,
                Ordering::AcqRel,
                Ordering::Relaxed,
            ) {
                Ok(_) => {
                    self.route_write_failures_injected
                        .fetch_add(1, Ordering::Relaxed);
                    return InternalSnafu {
                        message: "injected broker_sub_route write failure",
                    }
                    .fail();
                }
                Err(cur) => prev = cur,
            }
        }

        let ordinary: Vec<OrdinaryRouteChange> = added
            .iter()
            .map(|f| OrdinaryRouteChange {
                filter: f.clone(),
                present: true,
            })
            .chain(removed.iter().map(|f| OrdinaryRouteChange {
                filter: f.clone(),
                present: false,
            }))
            .collect();
        self.apply_route_batch(broker_id, incarnation_id, ordinary, Vec::new())
            .await
    }

    /// Persist updated `$share` subscription weights (`0` deletes, `> 0` upserts) for a broker.
    pub async fn apply_broker_shared_route_deltas(
        &self,
        broker_id: i32,
        incarnation_id: u64,
        updates: &[(String, String, u32)],
    ) -> Result<(), BrokerError> {
        if updates.is_empty() {
            return Ok(());
        }
        let shared: Vec<SharedRouteChange> = updates
            .iter()
            .map(|(g, f, m)| SharedRouteChange {
                share_group: g.clone(),
                filter: f.clone(),
                local_members: *m,
            })
            .collect();
        self.apply_route_batch(broker_id, incarnation_id, Vec::new(), shared)
            .await
    }

    async fn apply_route_batch(
        &self,
        broker_id: i32,
        incarnation_id: u64,
        ordinary: Vec<OrdinaryRouteChange>,
        shared: Vec<SharedRouteChange>,
    ) -> Result<(), BrokerError> {
        let peer = Peer {
            broker_id,
            incarnation_id,
        };
        for _ in 0..3 {
            let base = self.route_version.load(Ordering::Acquire);
            match self
                .client
                .mutate(
                    BrokerCaller::Registered(peer),
                    BrokerMutation::ApplyRouteDelta {
                        base_route_version: base,
                        ordinary: ordinary.clone(),
                        shared: shared.clone(),
                    },
                    None,
                )
                .await
            {
                Ok((BrokerResult::ApplyRouteDelta(res), _)) => {
                    self.route_version
                        .store(res.route_version, Ordering::Release);
                    return Ok(());
                }
                Err(BrokerClientError::Broker(PmBrokerError::Conflict { current_version })) => {
                    self.route_version.store(current_version, Ordering::Release);
                }
                Err(e) => return Err(e.into()),
                Ok(other) => {
                    return MetadataSnafu {
                        message: format!("unexpected ApplyRouteDelta reply: {other:?}"),
                    }
                    .fail();
                }
            }
        }
        MetadataSnafu {
            message: "ApplyRouteDelta conflicted repeatedly",
        }
        .fail()
    }

    /// Delete all persisted subscription routes (ordinary and shared) owned by a confirmed-dead
    /// broker incarnation in bounded pages.
    pub async fn delete_broker_routes(
        &self,
        broker_id: i32,
        incarnation_id: u64,
    ) -> Result<(), BrokerError> {
        let dead_peer = Peer {
            broker_id,
            incarnation_id,
        };
        let mut cursor = None;
        loop {
            let (res, _) = self
                .mutate_registered(BrokerMutation::DropRoutes { dead_peer, cursor })
                .await?;
            match res {
                BrokerResult::DropRoutes(r) => {
                    if r.done {
                        return Ok(());
                    }
                    cursor = r.next;
                }
                other => {
                    return MetadataSnafu {
                        message: format!("unexpected DropRoutes reply: {other:?}"),
                    }
                    .fail();
                }
            }
        }
    }
}
