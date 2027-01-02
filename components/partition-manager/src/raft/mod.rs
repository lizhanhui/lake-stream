mod log;
pub(crate) mod network;
pub(crate) mod snapshot;
mod state;

use std::collections::BTreeMap;
use std::path::PathBuf;
use std::sync::Arc;
use std::sync::atomic::Ordering;

use openraft::SnapshotPolicy;
use openraft::async_runtime::WatchReceiver;
use openraft::raft::ReadPolicy;
use partition_api::broker::{
    BrokerError, BrokerMutateRequest, BrokerPolicy, BrokerQuery, BrokerReply,
    MAX_BROKER_COMMAND_BYTES,
};
use serde::{Deserialize, Serialize};
use tokio::net::TcpListener;
use uuid::Uuid;

use crate::broker::rocks as broker_rocks;
use crate::broker::{BrokerRaftCommand, ClockGuard, PmEntry, PmOutcome};
use crate::errors::{raft_error, storage_error};
use crate::health::PmMetrics;
use crate::{
    ClusterMismatchSnafu, Command, InvalidConfigSnafu, NotLeaderSnafu, Outcome, Result, View,
};

#[derive(Debug, Default, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Peer {
    pub id: u64,
    pub addr: String,
}

impl std::fmt::Display for Peer {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{}@{}", self.id, self.addr)
    }
}

openraft::declare_raft_types!(pub C:
    D = PmEntry, R = PmOutcome, NodeId = u64, Node = Peer,
    LeaderId = openraft::impls::leader_id_std::LeaderId<u64, u64>,
);

pub(crate) type Node = openraft::Raft<C, state::Machine>;

pub struct Store {
    pub(crate) node: Node,
    pub(crate) snapshot_receiver: Arc<snapshot::SnapshotReceiver>,
    machine: state::Machine,
    disk: log::Disk,
    cluster: String,
    local_policy: BrokerPolicy,
    clock: ClockGuard,
    metrics: Arc<PmMetrics>,
    members: BTreeMap<u64, Peer>,
}

impl Store {
    pub async fn start(
        cluster: String,
        raft: &common::config::RaftConfig,
        bootstrap: bool,
        rocksdb: &common::config::RocksDbConfig,
        policy: BrokerPolicy,
        metrics: Arc<PmMetrics>,
        prebound_listener: Option<TcpListener>,
    ) -> Result<(Self, TcpListener)> {
        let id = raft.raft_node_id;
        if raft.raft_data_dir.is_empty() {
            return InvalidConfigSnafu {
                message: "raft_data_dir must be non-empty",
            }
            .fail();
        }
        let dir = PathBuf::from(&raft.raft_data_dir);
        let mut members = BTreeMap::new();
        let mut addresses = std::collections::BTreeSet::new();
        for p in &raft.raft_peers {
            let peer = Peer {
                id: p.node_id,
                addr: p.raft_addr.clone(),
            };
            if peer.id == 0
                || peer.addr.is_empty()
                || !addresses.insert(peer.addr.clone())
                || members.insert(peer.id, peer).is_some()
            {
                return InvalidConfigSnafu {
                    message: "invalid PM peers",
                }
                .fail();
            }
        }
        let local = members.get(&id).ok_or_else(|| {
            InvalidConfigSnafu {
                message: "PM node absent from peer list",
            }
            .build()
        })?;
        if bootstrap && members.keys().next() != Some(&id) {
            return InvalidConfigSnafu {
                message: "only the smallest voter ID can bootstrap",
            }
            .fail();
        }
        let socket = match prebound_listener {
            Some(s) => s,
            None => TcpListener::bind(&local.addr).await?,
        };
        let db = log::Disk(
            crate::rocksdb_store::open_rocksdb(
                &dir,
                rocksdb,
                &[rocksdb::DEFAULT_COLUMN_FAMILY_NAME],
                None,
            )
            .map_err(storage_error)?
            .db,
        );
        let identity = (cluster.clone(), id, members.clone());
        match db.read::<(String, u64, BTreeMap<u64, Peer>)>(b"pm_identity")? {
            Some(prior) if prior != identity => {
                return ClusterMismatchSnafu {
                    message: "PM directory belongs to a different group or voter",
                }
                .fail();
            }
            Some(_) => (),
            None => {
                if db.0.iterator(rocksdb::IteratorMode::Start).next().is_some() {
                    return ClusterMismatchSnafu {
                        message: "unrecognized PM directory",
                    }
                    .fail();
                }
                db.put(b"pm_identity", &identity).await?;
            }
        }
        let cfg = openraft::Config {
            cluster_name: format!("lake-pm-{cluster}"),
            heartbeat_interval: raft.raft_heartbeat_interval_ms.max(20),
            election_timeout_min: raft.raft_election_timeout_min_ms.max(60),
            election_timeout_max: raft
                .raft_election_timeout_max_ms
                .max(raft.raft_election_timeout_min_ms + 50),
            snapshot_policy: SnapshotPolicy::LogsSinceLast(
                raft.raft_snapshot_logs_threshold.max(100),
            ),
            max_in_snapshot_log_to_keep: 16,
            max_payload_entries: 8,
            enable_pre_vote: Some(true),
            ..Default::default()
        }
        .validate()
        .map_err(raft_error)?;
        let snapshot_dir = dir.join("snapshots");
        let snapshot_receiver = Arc::new(snapshot::SnapshotReceiver::new(snapshot_dir.clone()));
        let machine = state::Machine::new(
            db.clone(),
            cluster.clone(),
            policy.clone(),
            snapshot_dir,
            Arc::clone(&metrics),
        )
        .map_err(storage_error)?;
        if !machine.check_persisted_policy()? {
            return InvalidConfigSnafu {
                message: "local [broker_metadata] config mismatches persisted PM BrokerPolicy",
            }
            .fail();
        }
        let node = Node::new(
            id,
            Arc::new(cfg),
            network::Network(cluster.clone()),
            db.clone(),
            machine.clone(),
        )
        .await
        .map_err(raft_error)?;
        if bootstrap && !node.is_initialized().await.map_err(raft_error)? {
            node.initialize(members.clone()).await.map_err(raft_error)?;
        }
        let clock = ClockGuard::new(policy.max_clock_error_ms);
        Ok((
            Self {
                node,
                snapshot_receiver,
                machine,
                disk: db,
                cluster,
                local_policy: policy,
                clock,
                metrics,
                members,
            },
            socket,
        ))
    }

    pub fn leader(&self) -> Option<Peer> {
        let id = self.node.metrics().borrow_watched().current_leader?;
        self.members.get(&id).cloned()
    }

    pub fn member(&self, hint: &Peer) -> Option<Peer> {
        self.members.get(&hint.id).filter(|p| *p == hint).cloned()
    }

    pub async fn view(&self) -> Result<View> {
        let term = self.node.metrics().borrow_watched().current_term;
        self.node
            .ensure_linearizable(ReadPolicy::ReadIndex)
            .await
            .map_err(raft_error)?;
        let catalog = self.machine.catalog()?;
        if term != self.node.metrics().borrow_watched().current_term {
            return NotLeaderSnafu.fail();
        }
        Ok(View { term, catalog })
    }

    pub async fn execute(&self, cmd: Command) -> Result<Outcome> {
        match self
            .node
            .client_write(PmEntry::Placement(cmd))
            .await
            .map_err(raft_error)?
            .data
        {
            PmOutcome::Placement(outcome) => Ok(outcome),
            PmOutcome::Broker(_) => Ok(Err(crate::Rejection::InvalidRequest)),
        }
    }

    fn sample_checked_clock(&self) -> std::result::Result<u64, BrokerError> {
        let floor = broker_rocks::read_counters(&self.disk.0)
            .map(|c| c.time_floor_ms)
            .unwrap_or(0);
        match self.clock.sample_checked(floor) {
            Ok(now) => Ok(now),
            Err(_) => {
                self.metrics.clock_fault.store(true, Ordering::Release);
                Err(BrokerError::Busy)
            }
        }
    }

    async fn ensure_policy_initialized(&self) -> Result<std::result::Result<(), BrokerError>> {
        if self.metrics.policy_mismatch.load(Ordering::Acquire) {
            return Ok(Err(BrokerError::Invalid {
                message: "PM BrokerPolicy config mismatch".into(),
            }));
        }
        self.node
            .ensure_linearizable(ReadPolicy::ReadIndex)
            .await
            .map_err(raft_error)?;
        if broker_rocks::read_policy(&self.disk.0)?.is_some() {
            return Ok(Ok(()));
        }
        let stamp_ms = match self.sample_checked_clock() {
            Ok(t) => t,
            Err(err) => return Ok(Err(err)),
        };
        let cmd = BrokerRaftCommand::InitPolicy {
            cluster: self.cluster.clone(),
            policy: self.local_policy.clone(),
            namespace_id: Uuid::new_v4(),
            stamp_ms,
        };
        match self
            .node
            .client_write(PmEntry::Broker(cmd))
            .await
            .map_err(raft_error)?
            .data
        {
            PmOutcome::Broker(BrokerReply::Ok { .. }) => Ok(Ok(())),
            PmOutcome::Broker(BrokerReply::Rejected(err)) => Ok(Err(err)),
            PmOutcome::Placement(_) => Ok(Err(BrokerError::Busy)),
        }
    }

    pub async fn broker_query(&self, query: &BrokerQuery) -> Result<BrokerReply> {
        if let Err(err) = self.ensure_policy_initialized().await? {
            return Ok(BrokerReply::Rejected(err));
        }
        let now_ms = match self.sample_checked_clock() {
            Ok(t) => t,
            Err(err) => return Ok(BrokerReply::Rejected(err)),
        };

        // For ListLive: remain a pure read when no peers are due; otherwise settle bounded
        // expiries via leader-internal Raft commands before taking the live snapshot.
        if matches!(query, BrokerQuery::ListLive { .. }) {
            for round in 0..4 {
                self.node
                    .ensure_linearizable(ReadPolicy::ReadIndex)
                    .await
                    .map_err(raft_error)?;
                let snap = self.disk.0.snapshot();
                if !broker_rocks::has_due_expiries(&snap, now_ms)? {
                    break;
                }
                if round == 3 {
                    return Ok(BrokerReply::Rejected(BrokerError::Busy));
                }
                let settle = BrokerRaftCommand::SettleExpiries {
                    cluster: self.cluster.clone(),
                    stamp_ms: now_ms,
                    max_count: 64,
                };
                self.node
                    .client_write(PmEntry::Broker(settle))
                    .await
                    .map_err(raft_error)?;
            }
        }

        let term = self.node.metrics().borrow_watched().current_term;
        self.node
            .ensure_linearizable(ReadPolicy::ReadIndex)
            .await
            .map_err(raft_error)?;
        let snap = self.disk.0.snapshot();
        let reply = broker_rocks::execute_query(&snap, query, now_ms)?;
        if term != self.node.metrics().borrow_watched().current_term {
            return NotLeaderSnafu.fail();
        }
        Ok(reply)
    }

    pub async fn broker_mutate(&self, req: &BrokerMutateRequest) -> Result<BrokerReply> {
        if let Err(err) = self.ensure_policy_initialized().await? {
            return Ok(BrokerReply::Rejected(err));
        }
        let term = self.node.metrics().borrow_watched().current_term;
        if term == 0 {
            return NotLeaderSnafu.fail();
        }
        let stamp_ms = match self.sample_checked_clock() {
            Ok(t) => t,
            Err(err) => return Ok(BrokerReply::Rejected(err)),
        };
        if matches!(
            req.op,
            partition_api::broker::BrokerMutation::AcquireGroup { .. }
                | partition_api::broker::BrokerMutation::BeginGroupUpload { .. }
                | partition_api::broker::BrokerMutation::AbortGroupUpload { .. }
                | partition_api::broker::BrokerMutation::PutGroupSnapshot { .. }
                | partition_api::broker::BrokerMutation::CommitOffsets { .. }
        ) {
            for round in 0..4 {
                self.node
                    .ensure_linearizable(ReadPolicy::ReadIndex)
                    .await
                    .map_err(raft_error)?;
                let snap = self.disk.0.snapshot();
                if !broker_rocks::has_due_expiries(&snap, stamp_ms)? {
                    break;
                }
                if round == 3 {
                    return Ok(BrokerReply::Rejected(BrokerError::Busy));
                }
                let settle = BrokerRaftCommand::SettleExpiries {
                    cluster: self.cluster.clone(),
                    stamp_ms,
                    max_count: 64,
                };
                self.node
                    .client_write(PmEntry::Broker(settle))
                    .await
                    .map_err(raft_error)?;
            }
        }
        let cmd = BrokerRaftCommand::Mutate {
            cluster: self.cluster.clone(),
            term,
            stamp_ms,
            req: req.clone(),
        };
        let entry = PmEntry::Broker(cmd);
        let encoded_len = serde_json::to_vec(&entry)?.len();
        if encoded_len > MAX_BROKER_COMMAND_BYTES {
            return Ok(BrokerReply::Rejected(BrokerError::Capacity {
                message: format!(
                    "encoded broker Raft command ({encoded_len} bytes) exceeds {MAX_BROKER_COMMAND_BYTES} byte limit"
                ),
            }));
        }
        match self
            .node
            .client_write(entry)
            .await
            .map_err(raft_error)?
            .data
        {
            PmOutcome::Broker(reply) => Ok(reply),
            PmOutcome::Placement(_) => Ok(BrokerReply::Rejected(BrokerError::Busy)),
        }
    }

    pub async fn stop(&self) -> Result<()> {
        self.node.shutdown().await.map_err(raft_error)?;
        Ok(())
    }
}
