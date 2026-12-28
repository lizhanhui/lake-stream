pub mod apply;
mod epoch_transition;
mod extents;
pub mod fb;
mod leadership;
pub mod log_store;
mod nodes;
pub mod queries;
pub mod schema;
pub mod state_machine;
mod streams;
#[cfg(test)]
mod tests;
pub mod types;

use std::collections::BTreeMap;
use std::path::PathBuf;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;

use common::config::{RaftPeerConfig, StreamManagerConfig};
use common::errors::{InternalSnafu, StorageError};
use log::{info, warn};
use openraft::async_runtime::WatchReceiver;
use openraft::errors::{ClientWriteError, RaftError};
use openraft::raft::ReadPolicy;
use openraft::raft::linearizable_read::Linearizer;
use openraft::{Config as OpenRaftConfig, LinearizerOption, Raft, SnapshotPolicy};
use parking_lot::RwLock;
use rocksdb::statistics::Ticker;
use rocksdb::{DB, Options};

use self::log_store::RocksLogStore;
use self::queries::{SnapReader, wall_now_ms};
use self::schema::{
    ALL_CFS, CF_SM_METADATA, CountersRecord, KEY_SM_COUNTERS, OpenedRocksDb, cf,
    open_rocksdb_with_config,
};
use self::state_machine::RocksStateMachine;
use self::types::{RaftCommandData, RaftResponse, SmPeerNode, SmRaft};
use crate::peer::client::{PeerClientPool, ProposeCmdOutcome};
use crate::peer::network::SmRaftNetworkFactory;

/// OpenRaft 0.10 + RocksDB metadata backend for `StreamManager`.
pub struct RaftMetadataBackend {
    node_id: u64,
    self_peer_addr: String,
    raft: Arc<SmRaft>,
    db: Arc<DB>,
    db_options: Arc<Options>,
    statistics_enabled: bool,
    snapshot_lock: Arc<RwLock<()>>,
    last_stamped_ms: Arc<AtomicU64>,
    peer_client: PeerClientPool,
    request_timeout: Duration,
    leader_lease: Duration,
    snapshot_dir: PathBuf,
}

const SCHEDULE_KEY: &[u8] = b"schedule_intent_v1";

impl RaftMetadataBackend {
    /// Open RocksDB, construct `RocksLogStore` & `RocksStateMachine`, and start
    /// the embedded OpenRaft node.
    pub async fn start(
        config: &StreamManagerConfig,
        self_peer_addr: String,
        peer_client: PeerClientPool,
    ) -> Result<Arc<Self>, StorageError> {
        let raft = &config.raft;
        if raft.raft_node_id == 0 {
            return InternalSnafu {
                message: "raft_node_id must be >= 1 when metadata_backend = \"raft\"",
            }
            .fail();
        }
        if raft.raft_data_dir.is_empty() {
            return InternalSnafu {
                message: "raft_data_dir must be non-empty when metadata_backend = \"raft\"",
            }
            .fail();
        }
        config
            .rocksdb
            .validate()
            .map_err(|message| InternalSnafu { message }.build())?;

        let data_dir = PathBuf::from(&raft.raft_data_dir);
        let snapshot_dir = data_dir.join("snapshots");
        let OpenedRocksDb { db, db_options } = open_rocksdb_with_config(&data_dir, &config.rocksdb)
            .map_err(|e| {
                InternalSnafu {
                    message: format!("open RocksDB at {}: {e}", data_dir.display()),
                }
                .build()
            })?;
        let statistics_enabled = config.rocksdb.enable_statistics;

        // Seed monotonic timestamp floor from persisted counters.
        let persisted_ms = db
            .get_cf(cf(&db, CF_SM_METADATA), KEY_SM_COUNTERS)
            .ok()
            .flatten()
            .and_then(|b| CountersRecord::decode(&b).ok())
            .map_or(0, |c| c.last_stamped_ms);

        let snapshot_lock = Arc::new(RwLock::new(()));
        let log_store = RocksLogStore::new(Arc::clone(&db));
        let state_machine = RocksStateMachine::new(
            Arc::clone(&db),
            snapshot_dir.clone(),
            Arc::clone(&snapshot_lock),
        )
        .map_err(|e| {
            InternalSnafu {
                message: format!("init RocksStateMachine: {e}"),
            }
            .build()
        })?;

        let raft_cfg = OpenRaftConfig {
            cluster_name: "lake-stream-sm".to_string(),
            heartbeat_interval: raft.raft_heartbeat_interval_ms.max(20),
            election_timeout_min: raft.raft_election_timeout_min_ms.max(60),
            election_timeout_max: raft
                .raft_election_timeout_max_ms
                .max(raft.raft_election_timeout_min_ms + 50),
            snapshot_policy: SnapshotPolicy::LogsSinceLast(
                raft.raft_snapshot_logs_threshold.max(100),
            ),
            max_in_snapshot_log_to_keep: 1000,
            enable_pre_vote: Some(true),
            enable_local_lease_read: Some(true),
            ..Default::default()
        };
        let raft_cfg = Arc::new(raft_cfg.validate().map_err(|e| {
            InternalSnafu {
                message: format!("invalid OpenRaft config: {e}"),
            }
            .build()
        })?);

        let leader_lease = Duration::from_millis(raft_cfg.election_timeout_max);
        let network = SmRaftNetworkFactory::new(peer_client.clone());
        let raft_node = Raft::new(
            raft.raft_node_id,
            raft_cfg,
            network,
            log_store,
            state_machine,
        )
        .await
        .map_err(|e| {
            InternalSnafu {
                message: format!("start OpenRaft node {}: {e}", raft.raft_node_id),
            }
            .build()
        })?;

        Ok(Arc::new(Self {
            node_id: raft.raft_node_id,
            self_peer_addr,
            raft: Arc::new(raft_node),
            db,
            db_options,
            statistics_enabled,
            snapshot_lock,
            last_stamped_ms: Arc::new(AtomicU64::new(persisted_ms)),
            peer_client,
            request_timeout: Duration::from_millis(config.request_timeout_ms.max(500)),
            leader_lease,
            snapshot_dir,
        }))
    }

    pub fn node_id(&self) -> u64 {
        self.node_id
    }

    pub fn self_peer_addr(&self) -> &str {
        &self.self_peer_addr
    }

    pub fn raft(&self) -> &SmRaft {
        &self.raft
    }

    pub fn snapshot_staging_dir(&self) -> PathBuf {
        self.snapshot_dir.join("staging")
    }

    /// Deterministically initialize the Raft cluster on first boot.
    ///
    /// - Single-node clusters initialize immediately.
    /// - Multi-node static peer lists designate the lowest `node_id` as the
    ///   bootstrap initiator (waiting asynchronously for peer `raft_port` sockets
    ///   to accept connections so cold-booting StatefulSets never race).
    pub async fn bootstrap_if_needed(
        self: &Arc<Self>,
        peers: &[RaftPeerConfig],
        self_node: SmPeerNode,
    ) -> Result<(), StorageError> {
        let already_init = self.raft.is_initialized().await.map_err(|e| {
            InternalSnafu {
                message: format!("check raft is_initialized: {e}"),
            }
            .build()
        })?;
        if already_init {
            return Ok(());
        }

        let default_rpc_port = self_node
            .rpc_addr
            .rsplit_once(':')
            .map(|(_, port)| port)
            .filter(|port| !port.is_empty());
        let mut members: BTreeMap<u64, SmPeerNode> = BTreeMap::new();
        for p in peers {
            let rpc_addr = if !p.rpc_addr.is_empty() {
                p.rpc_addr.clone()
            } else if let (Some(port), Some((host, _))) =
                (default_rpc_port, p.raft_addr.rsplit_once(':'))
            {
                format!("{host}:{port}")
            } else {
                p.raft_addr.clone()
            };
            members.insert(
                p.node_id,
                SmPeerNode {
                    raft_addr: p.raft_addr.clone(),
                    rpc_addr,
                },
            );
        }
        members.insert(self.node_id, self_node);

        if members.len() == 1 {
            match self.raft.initialize(members).await {
                Ok(()) => info!(
                    "Raft single-node cluster initialized (node_id={})",
                    self.node_id
                ),
                Err(RaftError::APIError(openraft::errors::InitializeError::NotAllowed(_))) => {}
                Err(e) => {
                    return InternalSnafu {
                        message: format!("initialize single-node Raft: {e}"),
                    }
                    .fail();
                }
            }
            return Ok(());
        }

        let min_id = *members.keys().next().unwrap();
        if self.node_id != min_id {
            info!(
                "Raft node {} waiting for cluster bootstrap from node {}",
                self.node_id, min_id
            );
            return Ok(());
        }

        let this = Arc::clone(self);
        tokio::spawn(async move {
            loop {
                if this.raft.is_initialized().await.unwrap_or(true) {
                    return;
                }
                let mut all_reachable = true;
                for (&nid, peer) in &members {
                    if nid == this.node_id {
                        continue;
                    }
                    let ok = tokio::time::timeout(
                        Duration::from_millis(200),
                        tokio::net::TcpStream::connect(&peer.raft_addr),
                    )
                    .await
                    .is_ok_and(|r| r.is_ok());
                    if !ok {
                        all_reachable = false;
                        break;
                    }
                }
                if all_reachable {
                    match this.raft.initialize(members.clone()).await {
                        Ok(()) => {
                            info!(
                                "Raft multi-node cluster initialized by node {} ({} voters)",
                                this.node_id,
                                members.len()
                            );
                            return;
                        }
                        Err(RaftError::APIError(
                            openraft::errors::InitializeError::NotAllowed(_),
                        )) => return,
                        Err(e) => {
                            warn!("Raft initialize attempt failed (will retry): {e}");
                        }
                    }
                }
                tokio::time::sleep(Duration::from_millis(50)).await;
            }
        });
        Ok(())
    }

    /// Generate a monotonically non-decreasing leader wall-clock timestamp (ms).
    pub fn stamp_now_ms(&self) -> u64 {
        let wall = wall_now_ms();
        let mut prev = self.last_stamped_ms.load(Ordering::Acquire);
        loop {
            let next = wall.max(prev);
            match self.last_stamped_ms.compare_exchange_weak(
                prev,
                next,
                Ordering::AcqRel,
                Ordering::Acquire,
            ) {
                Ok(_) => return next,
                Err(cur) => prev = cur,
            }
        }
    }

    /// Returns `(current_term, last_applied_index)` for observability metrics.
    pub fn raft_term_and_applied(&self) -> (u64, u64) {
        let m = self.raft.metrics().borrow_watched().clone();
        (m.current_term, m.last_applied.map_or(0, |id| id.index()))
    }

    /// Snapshot live RocksDB statistics tickers and CF size properties when
    /// `rocksdb.enable_statistics = true`. Returns `None` when statistics are
    /// disabled.
    pub fn rocksdb_metrics_snapshot(&self) -> Option<crate::metrics::RocksDbMetricsSnapshot> {
        if !self.statistics_enabled {
            return None;
        }
        let mut memtable_bytes = 0u64;
        let mut live_sst_bytes = 0u64;
        let mut estimated_keys = 0u64;
        for cf_name in ALL_CFS {
            let handle = cf(&self.db, cf_name);
            if let Ok(Some(v)) = self
                .db
                .property_int_value_cf(handle, "rocksdb.cur-size-all-mem-tables")
            {
                memtable_bytes = memtable_bytes.saturating_add(v);
            }
            if let Ok(Some(v)) = self
                .db
                .property_int_value_cf(handle, "rocksdb.live-sst-files-size")
            {
                live_sst_bytes = live_sst_bytes.saturating_add(v);
            }
            if let Ok(Some(v)) = self
                .db
                .property_int_value_cf(handle, "rocksdb.estimate-num-keys")
            {
                estimated_keys = estimated_keys.saturating_add(v);
            }
        }
        Some(crate::metrics::RocksDbMetricsSnapshot {
            block_cache_hits: self.db_options.get_ticker_count(Ticker::BlockCacheHit),
            block_cache_misses: self.db_options.get_ticker_count(Ticker::BlockCacheMiss),
            bytes_written: self.db_options.get_ticker_count(Ticker::BytesWritten),
            bytes_read: self.db_options.get_ticker_count(Ticker::BytesRead),
            flush_write_bytes: self.db_options.get_ticker_count(Ticker::FlushWriteBytes),
            compact_read_bytes: self.db_options.get_ticker_count(Ticker::CompactReadBytes),
            compact_write_bytes: self.db_options.get_ticker_count(Ticker::CompactWriteBytes),
            wal_synced: self.db_options.get_ticker_count(Ticker::WalFileSynced),
            stall_micros: self.db_options.get_ticker_count(Ticker::StallMicros),
            memtable_bytes,
            live_sst_bytes,
            estimated_keys,
        })
    }

    pub async fn shutdown(&self) {
        if let Err(e) = self.raft.shutdown().await {
            warn!("OpenRaft node {} shutdown error: {e}", self.node_id);
        }
    }

    /// Propose a command locally on the Raft Leader (used by `PeerServer` for
    /// incoming `ProposeCmdReq`). Returns `Err(Ok(leader_peer_addr))` when this
    /// node is not the Leader.
    pub async fn propose_local_only(
        &self,
        cmd: RaftCommandData,
    ) -> Result<RaftResponse, Result<String, String>> {
        if let Ok(stamped) =
            flatbuffers::root::<self::fb::lake_stream::sm_raft::StampedCommand>(&cmd.0)
        {
            self.last_stamped_ms
                .fetch_max(stamped.now_ms(), Ordering::AcqRel);
        }
        match self.raft.client_write(cmd).await {
            Ok(resp) => Ok(resp.data),
            Err(RaftError::APIError(ClientWriteError::ForwardToLeader(fwd))) => {
                if let Some(node) = fwd.leader_node
                    && !node.raft_addr.is_empty()
                {
                    Err(Ok(node.raft_addr))
                } else if let Some(ep) = self.current_leader_endpoint() {
                    Err(Ok(ep.peer_addr))
                } else {
                    Err(Err("no Raft leader elected".to_string()))
                }
            }
            Err(e) => Err(Err(format!("Raft client_write failed: {e}"))),
        }
    }

    /// Forward a stamped command to `initial_leader_addr`, following at most one
    /// `LeaderHint` hop and propagating `ProposeCmdOutcome::Error` immediately
    /// from either hop.
    async fn propose_via_peer(
        peer_client: &PeerClientPool,
        self_peer_addr: &str,
        initial_leader_addr: &str,
        hop_base: u8,
        cmd_bytes: &[u8],
        timeout: Duration,
    ) -> Result<Option<RaftResponse>, StorageError> {
        match peer_client
            .propose_cmd(initial_leader_addr, hop_base, cmd_bytes, timeout)
            .await?
        {
            ProposeCmdOutcome::Response(r) => Ok(Some(r)),
            ProposeCmdOutcome::LeaderHint(hint) => {
                if hint == self_peer_addr {
                    return Ok(None);
                }
                match peer_client
                    .propose_cmd(&hint, hop_base.saturating_add(1), cmd_bytes, timeout)
                    .await?
                {
                    ProposeCmdOutcome::Response(r) => Ok(Some(r)),
                    ProposeCmdOutcome::Error(msg) => InternalSnafu { message: msg }.fail(),
                    ProposeCmdOutcome::LeaderHint(_) => Ok(None),
                }
            }
            ProposeCmdOutcome::Error(msg) => InternalSnafu { message: msg }.fail(),
        }
    }

    /// Propose a stamped command, transparently forwarding to the Raft Leader
    /// if invoked directly on a Follower SM (e.g. from test harnesses).
    async fn propose(&self, cmd: RaftCommandData) -> Result<RaftResponse, StorageError> {
        for attempt in 0..3 {
            match self.raft.client_write(cmd.clone()).await {
                Ok(resp) => return Ok(resp.data),
                Err(RaftError::APIError(ClientWriteError::ForwardToLeader(fwd))) => {
                    let target = fwd
                        .leader_node
                        .map(|n| n.raft_addr)
                        .filter(|a| !a.is_empty())
                        .or_else(|| self.current_leader_endpoint().map(|ep| ep.peer_addr));
                    let leader_addr = match target {
                        Some(a) => a,
                        None => {
                            let wait = self.request_timeout.min(Duration::from_millis(1500));
                            match self.wait_for_leader(wait).await {
                                Some(ep) if ep.peer_addr == self.self_peer_addr => continue,
                                Some(ep) => ep.peer_addr,
                                None => {
                                    return InternalSnafu {
                                        message: "no Raft leader available for metadata write",
                                    }
                                    .fail();
                                }
                            }
                        }
                    };
                    if leader_addr == self.self_peer_addr {
                        continue;
                    }
                    if let Some(resp) = Self::propose_via_peer(
                        &self.peer_client,
                        &self.self_peer_addr,
                        &leader_addr,
                        attempt as u8 + 1,
                        &cmd.0,
                        self.request_timeout,
                    )
                    .await?
                    {
                        return Ok(resp);
                    }
                }
                Err(e) => {
                    return InternalSnafu {
                        message: format!("Raft client_write error: {e}"),
                    }
                    .fail();
                }
            }
        }
        InternalSnafu {
            message: "Raft propose exhausted leadership retries",
        }
        .fail()
    }

    /// Execute a read-only closure over a point-in-time `rocksdb::Snapshot`
    /// guarded against concurrent `install_snapshot` CF replacement.
    async fn read_snap<F, T>(&self, f: F) -> Result<T, StorageError>
    where
        F: FnOnce(&SnapReader<'_>) -> Result<T, StorageError> + Send + 'static,
        T: Send + 'static,
    {
        let db = Arc::clone(&self.db);
        let lock = Arc::clone(&self.snapshot_lock);
        tokio::task::spawn_blocking(move || {
            let _guard = lock.read();
            let reader = SnapReader::new(&db);
            drop(_guard);
            f(&reader)
        })
        .await
        .map_err(|e| {
            InternalSnafu {
                message: format!("spawn_blocking RocksDB read failed: {e}"),
            }
            .build()
        })?
    }

    async fn await_linearizer_ready(
        &self,
        linearizer: Linearizer<types::SmRaftTypeConfig>,
        deadline: std::time::Instant,
        label: &str,
    ) -> Result<(), StorageError> {
        let remaining = deadline.saturating_duration_since(std::time::Instant::now());
        match linearizer
            .try_await_ready(&self.raft, Some(remaining))
            .await
        {
            Ok(Ok(_)) => Ok(()),
            Ok(Err(state)) => InternalSnafu {
                message: format!(
                    "{label} apply wait timed out after {:?} (applied={:?}, read_log_id={:?})",
                    self.request_timeout,
                    state.applied(),
                    state.read_log_id()
                ),
            }
            .fail(),
            Err(e) => InternalSnafu {
                message: format!("{label} apply wait failed: {e}"),
            }
            .fail(),
        }
    }

    /// Ensure linearizable read freshness via OpenRaft `ReadPolicy::ReadIndex`
    /// (fresh quorum heartbeat round-trip) when running on the Leader.
    /// Used by `/readyz`, leadership renewal, drain-safety, and router self-hint
    /// checks that explicitly verify live quorum reachability.
    pub async fn ensure_linearizable(&self) -> Result<(), StorageError> {
        let deadline = std::time::Instant::now() + self.request_timeout;
        let option = LinearizerOption::from(ReadPolicy::ReadIndex)
            .with_wait_timeout(self.leader_lease.min(self.request_timeout));
        let linearizer = self.raft.get_read_linearizer(option).await.map_err(|e| {
            InternalSnafu {
                message: format!("Raft ensure_linearizable failed: {e}"),
            }
            .build()
        })?;
        self.await_linearizer_ready(linearizer, deadline, "Raft ensure_linearizable")
            .await
    }

    /// Ensure linearizable read freshness via OpenRaft caller-side lease read
    /// (`enable_local_lease_read = true`), avoiding per-read quorum network RTTs
    /// and `RaftCore` queue round-trips while the leader lease is valid, and
    /// failing closed if the lease expires or leadership is lost.
    ///
    /// Unlike `ReadPolicy::LeaseRead` (which falls back to `RaftCore` with a zero
    /// wait timeout), the fallback option broadcasts a heartbeat and waits up to
    /// `min(leader_lease, request_timeout)` for a quorum acknowledgement, then
    /// bounds state-machine apply wait to the remaining `request_timeout` budget.
    /// Without this, a newly elected leader whose first quorum heartbeat has not
    /// yet been recorded rejects linearizable reads with `QuorumNotEnough`, and a
    /// post-heartbeat quorum loss before `noop_log_id` commits could block
    /// `await_ready` indefinitely.
    async fn ensure_linearizable_lease(&self) -> Result<(), StorageError> {
        let deadline = std::time::Instant::now() + self.request_timeout;
        // Same lease-validity bound as `LeaseRead` (`max_quorum_ack_age = None`),
        // with a bounded wait and heartbeat on stale quorum acknowledgement.
        let option = LinearizerOption::new(None, true)
            .with_wait_timeout(self.leader_lease.min(self.request_timeout));
        let linearizer = self
            .raft
            .get_local_read_linearizer(option)
            .await
            .map_err(|e| {
                InternalSnafu {
                    message: format!("Raft lease read failed: {e}"),
                }
                .build()
            })?;
        self.await_linearizer_ready(linearizer, deadline, "Raft lease read")
            .await
    }

    /// Execute a linearizable read on the Raft Leader using OpenRaft
    /// caller-side lease read, failing closed if leadership or
    /// lease validity is lost.
    async fn read_linearizable<F, T>(&self, f: F) -> Result<T, StorageError>
    where
        F: FnOnce(&SnapReader<'_>) -> Result<T, StorageError> + Send + 'static,
        T: Send + 'static,
    {
        self.ensure_linearizable_lease().await?;
        self.read_snap(f).await
    }
}
