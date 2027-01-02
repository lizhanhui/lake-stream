//! Narrow facade over [`BrokerMetadataClient`] translating broker domain requests into PM RPCs.
//!
//! No SQLx, MySQL, Refinery, or PM storage internals live here; all broker control-plane metadata
//! is mediated through [`partition_client::BrokerMetadataClient`].

use std::sync::Arc;
use std::time::Duration;

use parking_lot::RwLock;
use partition_client::broker::{
    BrokerCall, BrokerCaller, BrokerError as PmBrokerError, BrokerMutation, BrokerQuery,
    BrokerResult, Peer, PendingRouteCleanup,
};
use partition_client::{BrokerClientError, BrokerMetadataClient, Managers};

use crate::errors::{BrokerError, InternalSnafu, MetadataSnafu};

/// Shared PM-backed metadata facade owned by [`crate::BrokerContext`].
#[derive(Clone)]
pub struct BrokerMetadataStore {
    client: BrokerMetadataClient,
    local_peer: Arc<RwLock<Option<Peer>>>,
}

impl BrokerMetadataStore {
    /// Construct a new PM-backed metadata facade from the shared `Managers` handle.
    pub fn new(managers: Managers) -> Self {
        Self {
            client: managers.broker_metadata(),
            local_peer: Arc::new(RwLock::new(None)),
        }
    }

    pub fn client(&self) -> &BrokerMetadataClient {
        &self.client
    }

    /// Record the registered local `(broker_id, incarnation_id)` once registration succeeds.
    pub fn set_local_peer(&self, peer: Peer) {
        *self.local_peer.write() = Some(peer);
    }

    pub fn local_peer(&self) -> Result<Peer, BrokerError> {
        self.local_peer.read().ok_or_else(|| {
            InternalSnafu {
                message: "broker not registered with Partition Manager yet",
            }
            .build()
        })
    }

    /// Execute one read-only PM broker metadata query.
    pub async fn query(&self, query: BrokerQuery) -> Result<BrokerResult, BrokerError> {
        self.client.query(query, None).await.map_err(Into::into)
    }

    /// Execute one read-only PM broker metadata query with an explicit timeout budget.
    pub async fn query_with_budget(
        &self,
        query: BrokerQuery,
        budget: Duration,
    ) -> Result<BrokerResult, BrokerError> {
        self.client
            .query(query, Some(budget))
            .await
            .map_err(Into::into)
    }

    /// Execute one authenticated PM broker mutation on behalf of the registered local peer.
    pub async fn mutate_registered(
        &self,
        op: BrokerMutation,
    ) -> Result<(BrokerResult, bool), BrokerError> {
        let peer = self.local_peer()?;
        self.client
            .mutate(BrokerCaller::Registered(peer), op, None)
            .await
            .map_err(Into::into)
    }

    /// Execute one raw [`BrokerCall`] (mainly for diagnostics and health checks).
    pub async fn call(&self, call: BrokerCall) -> Result<(BrokerResult, bool), BrokerError> {
        self.client.call(call, None).await.map_err(Into::into)
    }

    /// List one page of confirmed-dead MQTT incarnations awaiting PS-KV route guard closure & purge.
    pub async fn list_pending_route_cleanups(
        &self,
    ) -> Result<Vec<PendingRouteCleanup>, BrokerError> {
        let mut out = Vec::new();
        let mut cursor = None;
        for _ in 0..16 {
            match self
                .client
                .query(BrokerQuery::ListPendingRouteCleanups { cursor }, None)
                .await?
            {
                BrokerResult::PendingRouteCleanups(page) => {
                    out.extend(page.entries);
                    cursor = page.next;
                    if cursor.is_none() {
                        break;
                    }
                }
                other => {
                    return MetadataSnafu {
                        message: format!("unexpected ListPendingRouteCleanups reply: {other:?}"),
                    }
                    .fail();
                }
            }
        }
        Ok(out)
    }

    /// Durably acknowledge in PM that PS-KV route guard closure & purge completed for `(peer, died_at_ms)`.
    pub async fn record_routes_cleared(
        &self,
        target: Peer,
        died_at_ms: u64,
    ) -> Result<(), BrokerError> {
        let peer = self.local_peer()?;
        match self
            .client
            .mutate(
                BrokerCaller::Registered(peer),
                BrokerMutation::RecordRoutesCleared { target, died_at_ms },
                None,
            )
            .await
        {
            Ok((BrokerResult::Ack, _)) => Ok(()),
            Err(BrokerClientError::Broker(PmBrokerError::NotFound)) => Ok(()),
            Err(e) => Err(e.into()),
            Ok(other) => MetadataSnafu {
                message: format!("unexpected RecordRoutesCleared reply: {other:?}"),
            }
            .fail(),
        }
    }
}
