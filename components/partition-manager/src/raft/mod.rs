mod log;
pub(crate) mod network;
mod state;
use crate::{
    ClusterMismatchSnafu, Command, InvalidConfigSnafu, NotLeaderSnafu, Outcome, Result, View,
    errors::{raft_error, storage_error},
};
use openraft::{SnapshotPolicy, async_runtime::WatchReceiver, raft::ReadPolicy};
use serde::{Deserialize, Serialize};
use std::{collections::BTreeMap, path::PathBuf, sync::Arc};
use tokio::net::TcpListener;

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
    D=Command, R=Outcome, NodeId=u64, Node=Peer,
    LeaderId=openraft::impls::leader_id_std::LeaderId<u64,u64>,
);
pub(crate) type Node = openraft::Raft<C, state::Machine>;
pub struct Store {
    pub(crate) node: Node,
    machine: state::Machine,
    members: BTreeMap<u64, Peer>,
}
impl Store {
    pub async fn start(
        cluster: String,
        raft: &common::config::RaftConfig,
        bootstrap: bool,
        rocksdb: &common::config::RocksDbConfig,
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
        // Preserve PM's single column family for log entries, votes, snapshots and catalog.
        let db = log::Disk(
            common::rocksdb_store::open_rocksdb(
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
        let machine = state::Machine::new(db.clone());
        let node = Node::new(
            id,
            Arc::new(cfg),
            network::Network(cluster.clone()),
            db,
            machine.clone(),
        )
        .await
        .map_err(raft_error)?;
        if bootstrap && !node.is_initialized().await.map_err(raft_error)? {
            node.initialize(members.clone()).await.map_err(raft_error)?;
        }
        Ok((
            Self {
                node,
                machine,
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
        let catalog = self.machine.image()?.catalog;
        if term != self.node.metrics().borrow_watched().current_term {
            return NotLeaderSnafu.fail();
        }
        Ok(View { term, catalog })
    }
    pub async fn execute(&self, cmd: Command) -> Result<Outcome> {
        Ok(self.node.client_write(cmd).await.map_err(raft_error)?.data)
    }
    pub async fn stop(&self) -> Result<()> {
        self.node.shutdown().await.map_err(raft_error)?;
        Ok(())
    }
}
