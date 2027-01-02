//! Partition Manager-backed registry, clock, liveness, and incarnation-death client helpers.

use std::collections::HashSet;

use partition_client::BrokerClientError;
use partition_client::broker::{
    BrokerAdvertisement, BrokerError as PmBrokerError, BrokerNodeRecord, DeathCandidate, Peer,
    RegisterOutcome, RegistrationStatus, RenewOutcome,
};
use uuid::Uuid;

use super::BrokerNodeInfo;
use crate::config::BoundBrokerPorts;
use crate::errors::{BrokerError, MetadataSnafu};
use crate::metadata::BrokerMetadataStore;

pub(super) fn node_info_from_record(rec: BrokerNodeRecord) -> BrokerNodeInfo {
    BrokerNodeInfo {
        broker_id: rec.peer.broker_id,
        host: rec.advertisement.host,
        kafka_port: rec.advertisement.kafka_port,
        mqtt_port: rec.advertisement.mqtt_port,
        mesh_port: rec.advertisement.mesh_port,
        ps_endpoint: rec.advertisement.ps_endpoint,
        sqs_enabled: rec.advertisement.sqs_enabled,
        rack: rec.advertisement.rack,
        incarnation_id: rec.peer.incarnation_id,
    }
}

/// Authoritative cluster wall clock (Unix milliseconds) from Partition Manager.
pub async fn cluster_now_ms(store: &BrokerMetadataStore) -> Result<u64, BrokerError> {
    store
        .client()
        .cluster_now()
        .await
        .map_err(BrokerError::from)
}

/// Read confirmed incarnation death time together with the authoritative PM cluster clock.
pub async fn owner_death_and_now(
    store: &BrokerMetadataStore,
    broker_id: i32,
    incarnation_id: u64,
) -> Result<(Option<u64>, u64), BrokerError> {
    let res = store
        .client()
        .death_and_now(Peer {
            broker_id,
            incarnation_id,
        })
        .await?;
    Ok((res.died_at_ms, res.now_ms))
}

/// Collect expired confirmed death records (> 24 h old) except any `(broker_id, incarnation_id)`
/// still referenced by active sessions or staging Wills in `active_owners`.
pub async fn gc_incarnation_deaths_except(
    store: &BrokerMetadataStore,
    active_owners: &HashSet<(i32, u64)>,
) -> Result<(), BrokerError> {
    let caller = store.local_peer()?;
    let page = store.client().list_death_candidates(None, 256).await?;
    let deletable: Vec<DeathCandidate> = page
        .candidates
        .into_iter()
        .filter(|c| !active_owners.contains(&(c.broker_id, c.incarnation_id)))
        .collect();
    if deletable.is_empty() {
        return Ok(());
    }
    store.client().collect_deaths(caller, deletable).await?;
    Ok(())
}

#[allow(clippy::too_many_arguments)]
pub(super) async fn register_broker_node(
    store: &BrokerMetadataStore,
    boot_id: Uuid,
    configured_broker_id: i32,
    host: &str,
    ports: BoundBrokerPorts,
    ps_endpoint: &str,
    sqs_enabled: bool,
    rack: &str,
    incarnation_id: u64,
) -> Result<RegisterOutcome, BrokerError> {
    let requested_id = (configured_broker_id > 0).then_some(configured_broker_id);
    // Read observed predecessor ONCE per boot; never rebase an in-flight boot on a concurrent winner.
    let observed_peer = match requested_id {
        Some(id) => store
            .client()
            .get_registration(id)
            .await?
            .map(|rec| rec.peer),
        None => None,
    };
    let adv = BrokerAdvertisement {
        host: host.to_owned(),
        kafka_port: ports.kafka_port,
        mqtt_port: ports.mqtt_port,
        mesh_port: ports.mesh_port,
        ps_endpoint: ps_endpoint.to_owned(),
        sqs_enabled,
        rack: rack.to_owned(),
    };
    let request_id = Uuid::new_v4();
    let valid_until_ms = store.client().next_valid_until_ms().await?;
    let (outcome, _) = store
        .client()
        .register(
            request_id,
            valid_until_ms,
            boot_id,
            requested_id,
            observed_peer,
            incarnation_id,
            adv,
        )
        .await?;
    Ok(outcome)
}

pub(super) async fn renew_broker_lease(
    store: &BrokerMetadataStore,
    peer: Peer,
    seq: u64,
) -> Result<Option<RenewOutcome>, BrokerError> {
    let request_id = Uuid::new_v4();
    let valid_until_ms = store.client().next_valid_until_ms().await?;
    match store
        .client()
        .renew(request_id, valid_until_ms, peer, seq)
        .await
    {
        Ok((outcome, _)) => Ok(Some(outcome)),
        Err(BrokerClientError::Broker(PmBrokerError::Fenced)) => Ok(None),
        Err(err) => Err(err.into()),
    }
}

pub(super) async fn fetch_live_brokers(
    store: &BrokerMetadataStore,
) -> Result<(Vec<BrokerNodeInfo>, u64, bool), BrokerError> {
    for _ in 0..4 {
        let mut out = Vec::new();
        let mut cursor = None;
        let mut kafka_epoch = 0u64;
        let mut ever_served_mqtt = false;
        let mut stale = false;
        loop {
            match store.client().list_live(cursor).await {
                Ok(page) => {
                    kafka_epoch = page.kafka_epoch;
                    ever_served_mqtt |= page.ever_served_mqtt;
                    out.extend(page.peers.into_iter().map(node_info_from_record));
                    cursor = page.next;
                    if cursor.is_none() {
                        break;
                    }
                }
                Err(BrokerClientError::Broker(PmBrokerError::StaleCursor)) => {
                    stale = true;
                    break;
                }
                Err(err) => return Err(err.into()),
            }
        }
        if !stale {
            return Ok((out, kafka_epoch, ever_served_mqtt));
        }
    }
    MetadataSnafu {
        message: "ListLive repeatedly hit StaleCursor under churn",
    }
    .fail()
}

pub(super) async fn check_incarnation_live(
    store: &BrokerMetadataStore,
    peer: Peer,
) -> Result<bool, BrokerError> {
    match store.client().check_registration(peer).await? {
        RegistrationStatus::Live { .. } => Ok(true),
        _ => Ok(false),
    }
}

pub(super) async fn confirm_target_expired(
    store: &BrokerMetadataStore,
    caller: Peer,
    target: Peer,
) -> Result<Option<u64>, BrokerError> {
    let res = store.client().confirm_expired(caller, target).await?;
    Ok(res.died_at_ms)
}

pub(super) async fn stop_local_peer(
    store: &BrokerMetadataStore,
    peer: Peer,
) -> Result<(), BrokerError> {
    match store.client().stop_peer(peer).await {
        Ok(()) | Err(BrokerClientError::Broker(PmBrokerError::Fenced)) => Ok(()),
        Err(err) => Err(err.into()),
    }
}
