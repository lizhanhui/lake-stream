pub mod apply;
pub mod fb;
pub mod log_store;
pub mod queries;
pub mod schema;
pub mod state_machine;
pub mod types;

use std::collections::{BTreeMap, HashMap};
use std::path::PathBuf;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;

use common::config::{RaftPeerConfig, StreamManagerConfig};
use common::errors::{InternalSnafu, StorageError};
use common::producer_state::ProducerStateUpdate;
use common::types::{
    Epoch, ExtentId, ExtentInfo, ExtentPolicy, ExtentProgressEntry, ExtentState, NodeDetail,
    NodeMetrics, NodeState, ReplicaDetail, StorageClass, StreamId, TimestampType,
};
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
use self::types::{
    RaftCommandData, RaftResponse, SmPeerNode, SmRaft, build_cmd_allocate_initial_extent,
    build_cmd_bump_epoch_and_seal_allocate, build_cmd_complete_phase2, build_cmd_create_stream,
    build_cmd_declare_stream, build_cmd_delete_stream, build_cmd_heartbeat_node,
    build_cmd_mark_node_alive_from_draining, build_cmd_mark_node_dead,
    build_cmd_mark_node_draining, build_cmd_mark_ready_if_current, build_cmd_note_phase2_failure,
    build_cmd_persist_node_metrics, build_cmd_prune_expired_metadata, build_cmd_reconcile_extents,
    build_cmd_record_activation_failure, build_cmd_record_extent_flushed,
    build_cmd_record_extent_progress_batch, build_cmd_record_extent_sealed,
    build_cmd_register_node, build_cmd_seal_epoch_only, build_cmd_supersede_activation,
};
use crate::metadata::types::{
    AllocatedTransition, AllocationSnapshot, ClusterInventorySnapshot, DrainSafetyStatus,
    EpochSealResult, EpochTransitionEventRow, EpochTransitionRow, ExtentRow, InitialActivation,
    InitialExtentAllocation, LeaderEndpoint, MetadataGcStats, NodeRow, SealContext,
    SeekTimestampDbResult, StaleExtentRow, StreamCleanupTargets, StreamReplicaRow, StreamRow,
    TransitionKind,
};
use crate::peer::client::{DrainSafetyOutcome, PeerClientPool, ProposeCmdOutcome};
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
    pub(crate) async fn schedule_state(
        &self,
    ) -> Result<(u64, Option<crate::metadata::schedule::Intent>), StorageError> {
        let term = self.raft_term_and_applied().0;
        let marker = self.read_linearizable(|r| r.schedule_intent()).await?;
        if !self.is_local_leader() || self.raft_term_and_applied().0 != term {
            return Err(crate::metadata::schedule::invalid("leadership changed"));
        }
        Ok((term, marker))
    }
    async fn local_schedule_write(
        &self,
        cmd: RaftCommandData,
    ) -> Result<RaftResponse, StorageError> {
        self.propose_local_only(cmd)
            .await
            .map_err(|_| crate::metadata::schedule::invalid("local Raft write failed"))
    }
    pub(crate) async fn set_schedule_intent(
        &self,
        f: &crate::metadata::schedule::Fence,
        clear: bool,
    ) -> Result<bool, StorageError> {
        let data = serde_json::to_vec(f).map_err(crate::metadata::schedule::invalid)?;
        let cmd = types::schedule_command(self.stamp_now_ms(), &data, clear);
        self.local_schedule_write(cmd)
            .await?
            .into_error_or(|r| match r {
                RaftResponse::Bool(v) => Ok(v),
                other => Err(other),
            })
    }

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

    pub fn is_local_leader(&self) -> bool {
        let m = self.raft.metrics().borrow_watched().clone();
        m.current_leader == Some(self.node_id)
    }

    /// Resolve the current Raft leader's `(rpc_addr, raft_addr)` from local Raft metrics.
    pub fn current_leader_endpoint(&self) -> Option<LeaderEndpoint> {
        let m = self.raft.metrics().borrow_watched().clone();
        let leader_id = m.current_leader?;
        let node = m.membership_config.membership().get_node(&leader_id)?;
        Some(LeaderEndpoint {
            node_id: node.rpc_addr.clone(),
            peer_addr: node.raft_addr.clone(),
        })
    }

    /// Wait up to `timeout` for a Raft leader to be elected and return its endpoint.
    pub async fn wait_for_leader(&self, timeout: Duration) -> Option<LeaderEndpoint> {
        if let Some(ep) = self.current_leader_endpoint() {
            return Some(ep);
        }
        let mut rx = self.raft.metrics();
        let deadline = tokio::time::Instant::now() + timeout;
        loop {
            let remaining = deadline.saturating_duration_since(tokio::time::Instant::now());
            if remaining.is_zero() {
                return None;
            }
            match tokio::time::timeout(remaining, rx.changed()).await {
                Ok(Ok(())) => {
                    if let Some(ep) = self.current_leader_endpoint() {
                        return Some(ep);
                    }
                }
                _ => return self.current_leader_endpoint(),
            }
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

    /// Inspect a stream by name directly from this node's local RocksDB state
    /// machine without requiring Raft leadership (used to observe follower
    /// replication/snapshot catch-up).
    pub async fn get_stream_by_name_local(
        &self,
        name: &str,
    ) -> Result<Option<StreamRow>, StorageError> {
        let name = name.to_string();
        self.read_snap(move |r| r.get_stream_by_name(&name)).await
    }

    /// Quorum-verified local readiness check executed on the Raft Leader.
    pub async fn ping_local(&self) -> Result<(), StorageError> {
        self.ensure_linearizable().await?;
        self.read_snap(|r| r.get_inventory_metrics().map(|_| ()))
            .await
    }

    /// Readiness check for `/readyz`:
    /// - On the local Leader: verifies quorum via `ReadPolicy::ReadIndex` so a
    ///   partitioned former Leader immediately fails `/readyz` (`503`).
    /// - On a Follower: verifies local RocksDB readability and forwards a
    ///   lightweight `PingReq` to the active Leader to confirm connectivity
    ///   and cluster quorum.
    pub async fn ping(&self) -> Result<(), StorageError> {
        if self.is_local_leader() {
            return self.ping_local().await;
        }
        let Some(ep) = self.current_leader_endpoint() else {
            return InternalSnafu {
                message: "Raft cluster has no elected leader",
            }
            .fail();
        };
        self.read_snap(|r| r.get_inventory_metrics().map(|_| ()))
            .await?;
        if ep.peer_addr == self.self_peer_addr {
            return self.ping_local().await;
        }
        self.peer_client
            .ping_leader(
                &ep.peer_addr,
                self.request_timeout.min(Duration::from_secs(2)),
            )
            .await
    }

    /// Linearizable local drain-safety query (used on Leader SM).
    pub async fn get_cluster_drain_safety_local(
        &self,
        exclude_node_id: Option<&str>,
    ) -> Result<DrainSafetyStatus, StorageError> {
        self.ensure_linearizable().await?;
        let ex = exclude_node_id.map(ToString::to_string);
        self.read_snap(move |r| r.get_cluster_drain_safety(ex.as_deref()))
            .await
    }

    /// Cluster drain-safety query that transparently forwards from Follower SM
    /// to the active Raft Leader.
    pub async fn get_cluster_drain_safety(
        &self,
        exclude_node_id: Option<&str>,
    ) -> Result<DrainSafetyStatus, StorageError> {
        if self.is_local_leader() {
            return self.get_cluster_drain_safety_local(exclude_node_id).await;
        }
        let Some(ep) = self
            .wait_for_leader(self.request_timeout.min(Duration::from_millis(1500)))
            .await
        else {
            return InternalSnafu {
                message: "no Raft leader available for drain-safety query",
            }
            .fail();
        };
        if ep.peer_addr == self.self_peer_addr {
            return self.get_cluster_drain_safety_local(exclude_node_id).await;
        }
        match self
            .peer_client
            .query_drain_safety(&ep.peer_addr, exclude_node_id, self.request_timeout)
            .await?
        {
            DrainSafetyOutcome::Status(s) => Ok(s),
            DrainSafetyOutcome::LeaderHint(hint) => {
                if hint == self.self_peer_addr {
                    self.get_cluster_drain_safety_local(exclude_node_id).await
                } else {
                    match self
                        .peer_client
                        .query_drain_safety(&hint, exclude_node_id, self.request_timeout)
                        .await?
                    {
                        DrainSafetyOutcome::Status(s) => Ok(s),
                        DrainSafetyOutcome::LeaderHint(_) => InternalSnafu {
                            message: "leader changed repeatedly during drain-safety query",
                        }
                        .fail(),
                        DrainSafetyOutcome::Error(msg) => InternalSnafu { message: msg }.fail(),
                    }
                }
            }
            DrainSafetyOutcome::Error(msg) => InternalSnafu { message: msg }.fail(),
        }
    }

    // ── Leadership ──

    pub async fn try_acquire_leadership(&self) -> Result<bool, StorageError> {
        if !self.is_local_leader() {
            return Ok(false);
        }
        Ok(self.ensure_linearizable().await.is_ok())
    }

    pub async fn renew_leadership(&self) -> Result<bool, StorageError> {
        self.try_acquire_leadership().await
    }

    /// Gracefully transfer Raft leadership to the most caught-up voter peer
    /// before shutting down.
    pub async fn release_leadership(&self) -> Result<(), StorageError> {
        if !self.is_local_leader() {
            return Ok(());
        }
        let metrics = self.raft.metrics().borrow_watched().clone();
        let voters: Vec<u64> = metrics
            .membership_config
            .membership()
            .voter_ids()
            .filter(|&id| id != self.node_id)
            .collect();
        if voters.is_empty() {
            return Ok(());
        }
        let best_target = if let Some(ref repl) = metrics.replication {
            voters
                .iter()
                .copied()
                .max_by_key(|id| {
                    repl.get(id)
                        .and_then(|opt| *opt)
                        .map_or(0u64, |log_id| log_id.index())
                })
                .unwrap_or(voters[0])
        } else {
            voters[0]
        };

        info!(
            "Raft node {} transferring leadership to voter {} on graceful stop",
            self.node_id, best_target
        );
        let _ = self.raft.trigger().transfer_leader(best_target).await;
        // Brief window for peer to take leadership before shutting down.
        let deadline = tokio::time::Instant::now() + Duration::from_millis(500);
        let mut rx = self.raft.metrics();
        while self.is_local_leader() && tokio::time::Instant::now() < deadline {
            let rem = deadline.saturating_duration_since(tokio::time::Instant::now());
            if tokio::time::timeout(rem, rx.changed()).await.is_err() {
                break;
            }
        }
        Ok(())
    }

    pub async fn get_leader_endpoint(&self) -> Result<Option<LeaderEndpoint>, StorageError> {
        Ok(self.current_leader_endpoint())
    }

    pub async fn get_leader(&self) -> Result<Option<String>, StorageError> {
        Ok(self.current_leader_endpoint().map(|ep| ep.node_id))
    }

    pub async fn shutdown(&self) {
        if let Err(e) = self.raft.shutdown().await {
            warn!("OpenRaft node {} shutdown error: {e}", self.node_id);
        }
    }

    // ── Stream operations ──

    #[allow(clippy::too_many_arguments)]
    pub async fn create_stream_with_initial_extent(
        &self,
        name: &str,
        replication_factor: u8,
        storage_class: StorageClass,
        timestamp_type: TimestampType,
        policy: ExtentPolicy,
        start_offset: u64,
        nodes: &[(String, u8)],
        epoch: Epoch,
        initial_activation: InitialActivation,
    ) -> Result<(StreamId, ExtentId, Option<EpochTransitionRow>), StorageError> {
        let cmd = build_cmd_create_stream(
            self.stamp_now_ms(),
            name,
            replication_factor,
            storage_class,
            timestamp_type,
            policy,
            start_offset,
            nodes,
            epoch,
            initial_activation.is_ready(),
            0,
        );
        self.propose(cmd).await?.into_error_or(|r| match r {
            RaftResponse::StreamCreated {
                stream_id,
                extent_id,
                transition,
            } => Ok((
                StreamId(stream_id),
                ExtentId(extent_id),
                transition.map(|w| (*w).into()),
            )),
            other => Err(other),
        })
    }

    pub async fn create_stream(
        &self,
        name: &str,
        replication_factor: u8,
        storage_class: StorageClass,
        timestamp_type: TimestampType,
        policy: ExtentPolicy,
        writer_token: u64,
    ) -> Result<(StreamId, EpochTransitionRow), StorageError> {
        let cmd = build_cmd_declare_stream(
            self.stamp_now_ms(),
            name,
            replication_factor,
            storage_class,
            timestamp_type,
            policy,
            writer_token,
        );
        self.propose(cmd).await?.into_error_or(|r| match r {
            RaftResponse::StreamDeclared {
                stream_id,
                transition,
            } => Ok((StreamId(stream_id), (*transition).into())),
            other => Err(other),
        })
    }

    pub async fn allocate_initial_extent(
        &self,
        stream_id: StreamId,
        nodes: &[(String, u8)],
    ) -> Result<InitialExtentAllocation, StorageError> {
        let cmd = build_cmd_allocate_initial_extent(self.stamp_now_ms(), stream_id, nodes);
        self.propose(cmd).await?.into_error_or(|r| match r {
            RaftResponse::InitialExtentAllocated(w) => Ok(w.into()),
            other => Err(other),
        })
    }

    pub async fn delete_stream(&self, stream_id: StreamId) -> Result<(), StorageError> {
        let cmd = build_cmd_delete_stream(self.stamp_now_ms(), stream_id);
        self.propose(cmd).await?.into_error_or(|r| match r {
            RaftResponse::Unit => Ok(()),
            other => Err(other),
        })
    }

    pub async fn get_stream_cleanup_targets(
        &self,
        stream_id: StreamId,
    ) -> Result<StreamCleanupTargets, StorageError> {
        self.read_linearizable(move |r| r.get_stream_cleanup_targets(stream_id))
            .await
    }

    pub async fn get_stream(&self, id: StreamId) -> Result<Option<StreamRow>, StorageError> {
        self.read_linearizable(move |r| r.get_stream(id)).await
    }

    pub async fn get_stream_by_name(&self, name: &str) -> Result<Option<StreamRow>, StorageError> {
        let name = name.to_string();
        self.read_linearizable(move |r| r.get_stream_by_name(&name))
            .await
    }

    pub async fn get_streams_with_mutable_extents(
        &self,
    ) -> Result<Vec<(StreamId, Epoch)>, StorageError> {
        Ok(self
            .get_streams_with_mutable_extents_and_rf()
            .await?
            .into_iter()
            .map(|(sid, ep, _)| (sid, ep))
            .collect())
    }

    pub async fn get_streams_with_mutable_extents_and_rf(
        &self,
    ) -> Result<Vec<(StreamId, Epoch, u8)>, StorageError> {
        self.read_linearizable(|r| r.get_streams_with_mutable_extents_and_rf())
            .await
    }

    pub async fn get_streams_without_mutable_extent(
        &self,
    ) -> Result<Vec<crate::metadata::SealedOnlyStreamInfo>, StorageError> {
        self.read_linearizable(|r| r.get_streams_without_mutable_extent())
            .await
    }

    pub async fn has_unflushed_immutable_extents_at_epoch(
        &self,
        stream_id: StreamId,
        epoch: Epoch,
    ) -> Result<bool, StorageError> {
        self.read_linearizable(move |r| {
            r.has_unflushed_immutable_extents_at_epoch(stream_id, epoch)
        })
        .await
    }

    pub async fn get_max_timestamp_at_or_before_epoch(
        &self,
        stream_id: StreamId,
        epoch: Epoch,
    ) -> Result<u64, StorageError> {
        self.read_linearizable(move |r| r.get_max_timestamp_at_or_before_epoch(stream_id, epoch))
            .await
    }

    pub async fn get_stream_replication_factor(
        &self,
        stream_id: StreamId,
    ) -> Result<u8, StorageError> {
        self.read_linearizable(move |r| r.get_stream_replication_factor(stream_id))
            .await
    }

    pub async fn get_stream_cache_extents(&self, stream_id: StreamId) -> Result<u16, StorageError> {
        self.read_linearizable(move |r| r.get_stream_cache_extents(stream_id))
            .await
    }

    pub async fn get_stream_capacity_bounds(
        &self,
        stream_id: StreamId,
    ) -> Result<(u32, u32), StorageError> {
        self.read_linearizable(move |r| r.get_stream_capacity_bounds(stream_id))
            .await
    }

    pub async fn get_stream_growth_factor(&self, stream_id: StreamId) -> Result<u8, StorageError> {
        self.read_linearizable(move |r| r.get_stream_growth_factor(stream_id))
            .await
    }

    pub async fn get_stream_epoch(&self, stream_id: StreamId) -> Result<Epoch, StorageError> {
        self.read_linearizable(move |r| r.get_stream_epoch(stream_id))
            .await
    }

    // ── Node registry & metrics ──

    pub async fn register_node(
        &self,
        node_id: &str,
        addr: &str,
        heartbeat_interval_ms: u32,
        availability_zone: &str,
        placement_group: &str,
    ) -> Result<(), StorageError> {
        self.register_node_with_incarnation(
            node_id,
            addr,
            heartbeat_interval_ms,
            availability_zone,
            placement_group,
            0,
        )
        .await
    }

    pub async fn register_node_with_incarnation(
        &self,
        node_id: &str,
        addr: &str,
        heartbeat_interval_ms: u32,
        availability_zone: &str,
        placement_group: &str,
        incarnation_id: u64,
    ) -> Result<(), StorageError> {
        self.register_node_with_capabilities(
            node_id,
            addr,
            heartbeat_interval_ms,
            availability_zone,
            placement_group,
            incarnation_id,
            false,
        )
        .await
    }

    #[allow(clippy::too_many_arguments)]
    pub async fn register_node_with_capabilities(
        &self,
        node_id: &str,
        addr: &str,
        heartbeat_interval_ms: u32,
        availability_zone: &str,
        placement_group: &str,
        incarnation_id: u64,
        journal_enabled: bool,
    ) -> Result<(), StorageError> {
        let cmd = build_cmd_register_node(
            self.stamp_now_ms(),
            node_id,
            addr,
            heartbeat_interval_ms,
            availability_zone,
            placement_group,
            incarnation_id,
            journal_enabled,
        );
        self.propose(cmd).await?.into_error_or(|r| match r {
            RaftResponse::Unit => Ok(()),
            other => Err(other),
        })
    }

    pub async fn update_heartbeat(&self, node_id: &str) -> Result<(), StorageError> {
        let cmd = build_cmd_heartbeat_node(self.stamp_now_ms(), node_id, None);
        self.propose(cmd).await?.into_error_or(|r| match r {
            RaftResponse::Unit => Ok(()),
            other => Err(other),
        })
    }

    pub async fn heartbeat_and_persist_metrics(
        &self,
        node_id: &str,
        metrics: &NodeMetrics,
    ) -> Result<(), StorageError> {
        let cmd = build_cmd_heartbeat_node(self.stamp_now_ms(), node_id, Some(metrics));
        self.propose(cmd).await?.into_error_or(|r| match r {
            RaftResponse::Unit => Ok(()),
            other => Err(other),
        })
    }

    pub async fn persist_node_metrics(
        &self,
        node_id: &str,
        metrics: &NodeMetrics,
    ) -> Result<(), StorageError> {
        let cmd = build_cmd_persist_node_metrics(self.stamp_now_ms(), node_id, metrics);
        self.propose(cmd).await?.into_error_or(|r| match r {
            RaftResponse::Unit => Ok(()),
            other => Err(other),
        })
    }

    pub async fn get_alive_nodes(&self) -> Result<Vec<NodeRow>, StorageError> {
        self.read_linearizable(|r| r.get_alive_nodes()).await
    }

    pub async fn get_draining_nodes(&self) -> Result<Vec<NodeRow>, StorageError> {
        self.read_linearizable(|r| r.get_draining_nodes()).await
    }

    pub async fn get_expired_nodes(&self) -> Result<Vec<NodeRow>, StorageError> {
        self.read_linearizable(|r| r.get_expired_nodes()).await
    }

    pub async fn mark_node_dead(&self, node_id: &str) -> Result<(), StorageError> {
        let cmd = build_cmd_mark_node_dead(self.stamp_now_ms(), node_id);
        self.propose(cmd).await?.into_error_or(|r| match r {
            RaftResponse::Unit => Ok(()),
            other => Err(other),
        })
    }

    pub async fn resolve_node(&self, target: &str) -> Result<Option<NodeRow>, StorageError> {
        let t = target.to_string();
        self.read_linearizable(move |r| r.resolve_node(&t)).await
    }

    pub async fn mark_node_draining(
        &self,
        node_id: &str,
        mode: common::types::IsolateMode,
    ) -> Result<NodeRow, StorageError> {
        let cmd = build_cmd_mark_node_draining(self.stamp_now_ms(), node_id, mode);
        self.propose(cmd).await?.into_error_or(|r| match r {
            RaftResponse::Node(n) => Ok((*n).into()),
            other => Err(other),
        })
    }

    pub async fn mark_node_alive_from_draining(
        &self,
        node_id: &str,
    ) -> Result<NodeRow, StorageError> {
        let cmd = build_cmd_mark_node_alive_from_draining(self.stamp_now_ms(), node_id);
        self.propose(cmd).await?.into_error_or(|r| match r {
            RaftResponse::Node(n) => Ok((*n).into()),
            other => Err(other),
        })
    }

    pub async fn get_active_streams_on_node(
        &self,
        node_addr: &str,
    ) -> Result<Vec<(StreamId, Epoch)>, StorageError> {
        let a = node_addr.to_string();
        self.read_linearizable(move |r| r.get_active_streams_on_node(&a))
            .await
    }

    pub async fn get_active_streams_on_draining_nodes(
        &self,
    ) -> Result<Vec<(StreamId, Epoch)>, StorageError> {
        self.read_linearizable(|r| r.get_active_streams_on_draining_nodes())
            .await
    }

    pub async fn has_draining_replica(
        &self,
        stream_id: StreamId,
        epoch: Epoch,
    ) -> Result<bool, StorageError> {
        self.read_linearizable(move |r| r.has_draining_replica(stream_id, epoch))
            .await
    }

    pub async fn get_unflushed_sealed_s3_extents_on_node(
        &self,
        node_addr: &str,
    ) -> Result<Vec<StaleExtentRow>, StorageError> {
        let a = node_addr.to_string();
        self.read_linearizable(move |r| r.get_unflushed_sealed_s3_extents_on_node(&a))
            .await
    }

    pub async fn is_node_draining(&self, node_id: &str) -> Result<bool, StorageError> {
        let nid = node_id.to_string();
        self.read_linearizable(move |r| r.is_node_draining(&nid))
            .await
    }

    pub async fn has_any_draining_node(&self) -> Result<bool, StorageError> {
        self.read_linearizable(|r| r.has_any_draining_node()).await
    }

    pub async fn describe_nodes(
        &self,
        target: Option<&str>,
    ) -> Result<Vec<NodeDetail>, StorageError> {
        let t = target.map(ToString::to_string);
        self.read_linearizable(move |r| r.describe_nodes(t.as_deref()))
            .await
    }

    pub async fn get_all_node_metrics(&self) -> Result<HashMap<String, NodeMetrics>, StorageError> {
        self.read_linearizable(|r| r.get_all_node_metrics()).await
    }

    pub async fn get_primary_counts_by_addr(&self) -> Result<HashMap<String, u32>, StorageError> {
        self.read_linearizable(|r| r.get_primary_counts_by_addr())
            .await
    }

    pub async fn get_allocation_snapshot(&self) -> Result<AllocationSnapshot, StorageError> {
        self.read_linearizable(|r| r.get_allocation_snapshot())
            .await
    }

    pub async fn get_seal_context(
        &self,
        stream_id: StreamId,
        expected_epoch: Epoch,
    ) -> Result<Option<SealContext>, StorageError> {
        self.read_linearizable(move |r| r.get_seal_context(stream_id, expected_epoch))
            .await
    }

    pub async fn get_epoch_durable_floor(
        &self,
        stream_id: StreamId,
        expected_epoch: Epoch,
    ) -> Result<Option<super::EpochDurableFloor>, StorageError> {
        self.read_linearizable(move |r| r.get_epoch_durable_floor(stream_id, expected_epoch))
            .await
    }

    pub async fn is_node_alive_by_addr(&self, addr: &str) -> Result<bool, StorageError> {
        let a = addr.to_string();
        self.read_linearizable(move |r| r.is_node_alive_by_addr(&a))
            .await
    }

    pub async fn get_stale_immutable_extents(
        &self,
        threshold_secs: u64,
    ) -> Result<Vec<StaleExtentRow>, StorageError> {
        self.read_linearizable(move |r| r.get_stale_immutable_extents(threshold_secs))
            .await
    }

    // ── Epoch seal & extents ──

    #[allow(clippy::too_many_arguments)]
    pub async fn bump_epoch_and_seal_allocate(
        &self,
        stream_id: StreamId,
        expected_epoch: Epoch,
        extent_id: ExtentId,
        end_offset: u64,
        first_timestamp_ms: u64,
        max_timestamp_ms: u64,
        nodes: &[(String, u8)],
        reconciled_extents: &[(ExtentId, u64, u64, ExtentState, u64, u64)],
        producer_state: &ProducerStateUpdate,
        initial_activation: InitialActivation,
    ) -> Result<(EpochSealResult, Option<AllocatedTransition>), StorageError> {
        self.bump_epoch_and_seal_allocate_inner(
            stream_id,
            expected_epoch,
            extent_id,
            end_offset,
            first_timestamp_ms,
            max_timestamp_ms,
            nodes,
            reconciled_extents,
            producer_state,
            false,
            initial_activation,
            None,
            crate::metadata::types::WalFenceCommit::default(),
        )
        .await
    }

    pub async fn bump_epoch_if_unready(
        &self,
        stream_id: StreamId,
        expected_epoch: Epoch,
        extent_id: ExtentId,
        start_offset: u64,
        nodes: &[(String, u8)],
    ) -> Result<(EpochSealResult, Option<AllocatedTransition>), StorageError> {
        self.bump_epoch_and_seal_allocate_inner(
            stream_id,
            expected_epoch,
            extent_id,
            start_offset,
            0,
            0,
            nodes,
            &[],
            &ProducerStateUpdate::Preserve,
            true,
            InitialActivation::Pending,
            None,
            crate::metadata::types::WalFenceCommit::default(),
        )
        .await
    }

    #[allow(clippy::too_many_arguments)]
    pub(crate) async fn bump_epoch_and_seal_allocate_inner(
        &self,
        stream_id: StreamId,
        expected_epoch: Epoch,
        extent_id: ExtentId,
        end_offset: u64,
        first_timestamp_ms: u64,
        max_timestamp_ms: u64,
        nodes: &[(String, u8)],
        reconciled_extents: &[(ExtentId, u64, u64, ExtentState, u64, u64)],
        producer_state: &ProducerStateUpdate,
        require_unready: bool,
        initial_activation: InitialActivation,
        schedule: Option<&crate::metadata::schedule::CommitGuard>,
        wal_fence: crate::metadata::types::WalFenceCommit,
    ) -> Result<(EpochSealResult, Option<AllocatedTransition>), StorageError> {
        let cmd = build_cmd_bump_epoch_and_seal_allocate(
            self.stamp_now_ms(),
            stream_id,
            expected_epoch,
            extent_id,
            end_offset,
            first_timestamp_ms,
            max_timestamp_ms,
            nodes,
            reconciled_extents,
            producer_state,
            require_unready,
            initial_activation.is_ready(),
            schedule
                .map(serde_json::to_vec)
                .transpose()
                .map_err(crate::metadata::schedule::invalid)?
                .as_deref(),
            wal_fence,
        );
        let response = if schedule.is_some() {
            self.local_schedule_write(cmd).await?
        } else {
            self.propose(cmd).await?
        };
        response.into_error_or(|r| match r {
            RaftResponse::EpochSeal(w) => Ok(w.into_result_and_allocated()),
            other => Err(other),
        })
    }

    #[allow(clippy::too_many_arguments)]
    pub async fn record_extent_sealed(
        &self,
        stream_id: StreamId,
        epoch: Epoch,
        sealed_extent_id: ExtentId,
        start_offset: u64,
        end_offset: u64,
        first_timestamp_ms: u64,
        max_timestamp_ms: u64,
        new_extent_id: ExtentId,
        producer_state: Option<&[u8]>,
    ) -> Result<bool, StorageError> {
        let cmd = build_cmd_record_extent_sealed(
            self.stamp_now_ms(),
            stream_id,
            epoch,
            sealed_extent_id,
            start_offset,
            end_offset,
            first_timestamp_ms,
            max_timestamp_ms,
            new_extent_id,
            producer_state,
        );
        self.propose(cmd).await?.into_error_or(|r| match r {
            RaftResponse::Bool(b) => Ok(b),
            other => Err(other),
        })
    }

    #[allow(clippy::too_many_arguments)]
    pub async fn seal_epoch_only(
        &self,
        stream_id: StreamId,
        expected_epoch: Epoch,
        sealed_extent_id: ExtentId,
        end_offset: u64,
        first_timestamp_ms: u64,
        max_timestamp_ms: u64,
        reconciled_extents: &[(ExtentId, u64, u64, ExtentState, u64, u64)],
        producer_state: &ProducerStateUpdate,
    ) -> Result<Option<(ExtentId, u64)>, StorageError> {
        let cmd = build_cmd_seal_epoch_only(
            self.stamp_now_ms(),
            stream_id,
            expected_epoch,
            sealed_extent_id,
            end_offset,
            first_timestamp_ms,
            max_timestamp_ms,
            reconciled_extents,
            producer_state,
        );
        self.propose(cmd).await?.into_error_or(|r| match r {
            RaftResponse::SealEpochOnly(opt) => Ok(opt.map(|(eid, off)| (ExtentId(eid), off))),
            other => Err(other),
        })
    }

    pub async fn get_immutable_extents_for_epoch(
        &self,
        stream_id: StreamId,
        epoch: Epoch,
    ) -> Result<Vec<ExtentRow>, StorageError> {
        self.read_linearizable(move |r| r.get_immutable_extents_for_epoch(stream_id, epoch))
            .await
    }

    pub async fn get_latest_immutable_extent_for_epoch(
        &self,
        stream_id: StreamId,
        epoch: Epoch,
    ) -> Result<Option<ExtentRow>, StorageError> {
        self.read_linearizable(move |r| r.get_latest_immutable_extent_for_epoch(stream_id, epoch))
            .await
    }

    pub async fn get_mutable_extent(
        &self,
        stream_id: StreamId,
    ) -> Result<Option<ExtentRow>, StorageError> {
        self.read_linearizable(move |r| r.get_mutable_extent(stream_id))
            .await
    }

    pub async fn get_latest_extent_at_epoch(
        &self,
        stream_id: StreamId,
        epoch: Epoch,
    ) -> Result<Option<ExtentRow>, StorageError> {
        self.read_linearizable(move |r| r.get_latest_extent_at_epoch(stream_id, epoch))
            .await
    }

    pub async fn get_extents(&self, stream_id: StreamId) -> Result<Vec<ExtentRow>, StorageError> {
        self.read_linearizable(move |r| r.get_extents(stream_id))
            .await
    }

    pub async fn get_mutable_extents_on_node(
        &self,
        node_addr: &str,
    ) -> Result<Vec<ExtentRow>, StorageError> {
        let a = node_addr.to_string();
        self.read_linearizable(move |r| r.get_mutable_extents_on_node(&a))
            .await
    }

    pub async fn get_replicas(
        &self,
        stream_id: StreamId,
        epoch: Epoch,
    ) -> Result<Vec<StreamReplicaRow>, StorageError> {
        self.read_linearizable(move |r| r.get_replicas(stream_id, epoch))
            .await
    }

    // ── Discovery & seek ──

    pub(crate) async fn get_replicas_with_node_state(
        &self,
        stream_id: StreamId,
        epoch: Epoch,
    ) -> Result<Vec<(ReplicaDetail, NodeState)>, StorageError> {
        self.read_linearizable(move |r| r.get_replicas_with_node_state(stream_id, epoch))
            .await
    }

    pub async fn get_replicas_with_liveness(
        &self,
        stream_id: StreamId,
        epoch: Epoch,
    ) -> Result<Vec<ReplicaDetail>, StorageError> {
        self.read_linearizable(move |r| r.get_replicas_with_liveness(stream_id, epoch))
            .await
    }

    pub async fn describe_stream_extents(
        &self,
        stream_id: StreamId,
        count: u32,
    ) -> Result<Vec<ExtentInfo>, StorageError> {
        self.read_linearizable(move |r| r.describe_stream_extents(stream_id, count))
            .await
    }

    pub async fn describe_extent(
        &self,
        stream_id: StreamId,
        extent_id: ExtentId,
    ) -> Result<Option<ExtentInfo>, StorageError> {
        self.read_linearizable(move |r| r.describe_extent(stream_id, extent_id))
            .await
    }

    pub async fn seek_extent(
        &self,
        stream_id: StreamId,
        offset: u64,
    ) -> Result<Option<ExtentInfo>, StorageError> {
        self.read_linearizable(move |r| r.seek_extent(stream_id, offset))
            .await
    }

    pub async fn get_stream_epoch_bootstrap(
        &self,
        stream_id: StreamId,
    ) -> Result<crate::metadata::types::EpochBootstrap, StorageError> {
        self.read_linearizable(move |r| r.get_stream_epoch_bootstrap(stream_id))
            .await
    }

    pub async fn get_stream_timestamp_floor_and_trim(
        &self,
        stream_id: StreamId,
    ) -> Result<(u64, u64), StorageError> {
        let b = self.get_stream_epoch_bootstrap(stream_id).await?;
        Ok((b.timestamp_floor_ms, b.trim_offset))
    }

    pub async fn seek_timestamp(
        &self,
        stream_id: StreamId,
        target_ts: u64,
    ) -> Result<Option<SeekTimestampDbResult>, StorageError> {
        self.seek_timestamp_with_hook(stream_id, target_ts, || async {})
            .await
    }

    pub async fn seek_timestamp_with_hook<F, Fut>(
        &self,
        stream_id: StreamId,
        target_ts: u64,
        after_sealed_query: F,
    ) -> Result<Option<SeekTimestampDbResult>, StorageError>
    where
        F: FnOnce() -> Fut,
        Fut: std::future::Future<Output = ()>,
    {
        let (result, invoke_hook) = self
            .read_linearizable(move |r| r.seek_timestamp_snapshot(stream_id, target_ts))
            .await?;
        if invoke_hook {
            after_sealed_query().await;
        }
        Ok(result)
    }

    // ── Progress, flush, reconcile, GC, metrics ──

    pub async fn record_extent_progress(
        &self,
        stream_id: StreamId,
        epoch: Epoch,
        extent_id: ExtentId,
        current_offset: u64,
    ) -> Result<(), StorageError> {
        let entry = ExtentProgressEntry {
            stream_id,
            epoch,
            extent_id,
            current_offset: common::types::Offset(current_offset),
        };
        self.record_extent_progress_batch(&[entry]).await
    }

    pub async fn record_extent_progress_batch(
        &self,
        entries: &[ExtentProgressEntry],
    ) -> Result<(), StorageError> {
        if entries.is_empty() {
            return Ok(());
        }
        let cmd = build_cmd_record_extent_progress_batch(self.stamp_now_ms(), entries);
        self.propose(cmd).await?.into_error_or(|r| match r {
            RaftResponse::Unit => Ok(()),
            other => Err(other),
        })
    }

    #[allow(clippy::too_many_arguments)]
    pub async fn record_extent_flushed(
        &self,
        stream_id: StreamId,
        epoch: Epoch,
        extent_id: ExtentId,
        start_offset: u64,
        end_offset: u64,
        s3_key: Option<&str>,
        first_timestamp_ms: u64,
        max_timestamp_ms: u64,
    ) -> Result<bool, StorageError> {
        let owned_default;
        let eff_key = match s3_key.filter(|k| !k.is_empty()) {
            Some(k) => k,
            None => {
                owned_default = format!("data/{}/{}_{}.dat", stream_id.0, start_offset, end_offset);
                &owned_default
            }
        };
        let cmd = build_cmd_record_extent_flushed(
            self.stamp_now_ms(),
            stream_id,
            epoch,
            extent_id,
            start_offset,
            end_offset,
            eff_key,
            first_timestamp_ms,
            max_timestamp_ms,
        );
        self.propose(cmd).await?.into_error_or(|r| match r {
            RaftResponse::Bool(b) => Ok(b),
            other => Err(other),
        })
    }

    pub async fn reconcile_extents(
        &self,
        stream_id: StreamId,
        epoch: Epoch,
        extents: &[(ExtentId, u64, u64, ExtentState)],
    ) -> Result<(), StorageError> {
        let cmd = build_cmd_reconcile_extents(self.stamp_now_ms(), stream_id, epoch, extents);
        self.propose(cmd).await?.into_error_or(|r| match r {
            RaftResponse::Unit => Ok(()),
            other => Err(other),
        })
    }

    pub async fn prune_expired_metadata(
        &self,
        retention_secs: u64,
        batch_size: u32,
    ) -> Result<MetadataGcStats, StorageError> {
        if retention_secs == 0 || batch_size == 0 {
            return Ok(MetadataGcStats::default());
        }
        let cmd = build_cmd_prune_expired_metadata(self.stamp_now_ms(), retention_secs, batch_size);
        self.propose(cmd).await?.into_error_or(|r| match r {
            RaftResponse::GcStats(s) => Ok(s.into()),
            other => Err(other),
        })
    }

    pub async fn get_inventory_metrics(&self) -> Result<ClusterInventorySnapshot, StorageError> {
        self.read_snap(|r| r.get_inventory_metrics()).await
    }

    // ── Epoch transitions ──

    pub async fn get_transition(
        &self,
        stream_id: StreamId,
        epoch: Epoch,
        kind: TransitionKind,
    ) -> Result<Option<EpochTransitionRow>, StorageError> {
        self.read_linearizable(move |r| r.get_transition(stream_id, epoch, kind))
            .await
    }

    pub async fn get_advance_transition(
        &self,
        stream_id: StreamId,
        epoch: Epoch,
    ) -> Result<Option<EpochTransitionRow>, StorageError> {
        self.get_transition(stream_id, epoch, TransitionKind::Advance)
            .await
    }

    pub async fn get_transition_by_new_extent(
        &self,
        stream_id: StreamId,
        new_extent_id: ExtentId,
    ) -> Result<Option<EpochTransitionRow>, StorageError> {
        self.read_linearizable(move |r| r.get_transition_by_new_extent(stream_id, new_extent_id))
            .await
    }

    pub async fn list_non_terminal_transitions(
        &self,
        limit: u32,
    ) -> Result<Vec<EpochTransitionRow>, StorageError> {
        self.read_linearizable(move |r| r.list_non_terminal_transitions(limit))
            .await
    }

    pub async fn list_transitions_for_stream(
        &self,
        stream_id: StreamId,
        limit: u32,
    ) -> Result<Vec<EpochTransitionRow>, StorageError> {
        self.read_linearizable(move |r| r.list_transitions_for_stream(stream_id, limit))
            .await
    }

    pub async fn get_transition_events(
        &self,
        stream_id: StreamId,
        epoch: Epoch,
        kind: TransitionKind,
        limit: u32,
    ) -> Result<Vec<EpochTransitionEventRow>, StorageError> {
        self.read_linearizable(move |r| r.get_transition_events(stream_id, epoch, kind, limit))
            .await
    }

    pub async fn is_epoch_ready(
        &self,
        stream_id: StreamId,
        epoch: Epoch,
    ) -> Result<bool, StorageError> {
        self.read_linearizable(move |r| r.is_epoch_ready(stream_id, epoch))
            .await
    }

    pub async fn has_seal_only_transition(
        &self,
        stream_id: StreamId,
        epoch: Epoch,
    ) -> Result<bool, StorageError> {
        self.read_linearizable(move |r| r.has_seal_only_transition(stream_id, epoch))
            .await
    }

    pub async fn record_activation_failure(
        &self,
        row: &EpochTransitionRow,
        error: &str,
        reason: &str,
        actor: &str,
    ) -> Result<bool, StorageError> {
        let cmd =
            build_cmd_record_activation_failure(self.stamp_now_ms(), row, error, reason, actor);
        self.propose(cmd).await?.into_error_or(|r| match r {
            RaftResponse::Bool(b) => Ok(b),
            other => Err(other),
        })
    }

    pub async fn supersede_activation(
        &self,
        row: &EpochTransitionRow,
        reason: &str,
        actor: &str,
    ) -> Result<bool, StorageError> {
        let cmd = build_cmd_supersede_activation(self.stamp_now_ms(), row, reason, actor);
        self.propose(cmd).await?.into_error_or(|r| match r {
            RaftResponse::Bool(b) => Ok(b),
            other => Err(other),
        })
    }

    pub async fn mark_ready_if_current(
        &self,
        row: &EpochTransitionRow,
    ) -> Result<bool, StorageError> {
        let cmd = build_cmd_mark_ready_if_current(self.stamp_now_ms(), row);
        self.propose(cmd).await?.into_error_or(|r| match r {
            RaftResponse::Bool(b) => Ok(b),
            other => Err(other),
        })
    }

    pub async fn complete_phase2(&self, row: &EpochTransitionRow) -> Result<bool, StorageError> {
        let cmd = build_cmd_complete_phase2(self.stamp_now_ms(), row);
        self.propose(cmd).await?.into_error_or(|r| match r {
            RaftResponse::Bool(b) => Ok(b),
            other => Err(other),
        })
    }

    pub async fn note_phase2_failure(
        &self,
        row: &EpochTransitionRow,
        error: &str,
    ) -> Result<bool, StorageError> {
        let cmd = build_cmd_note_phase2_failure(self.stamp_now_ms(), row, error);
        self.propose(cmd).await?.into_error_or(|r| match r {
            RaftResponse::Bool(b) => Ok(b),
            other => Err(other),
        })
    }

    pub async fn list_pending_phase2_up_to_epoch(
        &self,
        stream_id: StreamId,
        max_epoch: Epoch,
    ) -> Result<Vec<EpochTransitionRow>, StorageError> {
        self.read_linearizable(move |r| r.list_pending_phase2_up_to_epoch(stream_id, max_epoch))
            .await
    }

    pub async fn get_pending_phase2_for_extent(
        &self,
        stream_id: StreamId,
        prev_extent_id: ExtentId,
    ) -> Result<Option<EpochTransitionRow>, StorageError> {
        self.read_linearizable(move |r| r.get_pending_phase2_for_extent(stream_id, prev_extent_id))
            .await
    }

    pub async fn complete_phase2_for_extent(
        &self,
        stream_id: StreamId,
        prev_extent_id: ExtentId,
    ) -> Result<bool, StorageError> {
        let Some(row) = self
            .get_pending_phase2_for_extent(stream_id, prev_extent_id)
            .await?
        else {
            return Ok(false);
        };
        self.complete_phase2(&row).await
    }

    pub async fn get_commit_pending_extents(&self) -> Result<Vec<StaleExtentRow>, StorageError> {
        self.read_linearizable(|r| r.get_commit_pending_extents())
            .await
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::time::Duration;

    use futures_util::{SinkExt, StreamExt};
    use tokio::net::TcpListener;
    use tokio_util::codec::{FramedRead, FramedWrite, LengthDelimitedCodec};

    use super::RaftMetadataBackend;
    use crate::metadata::raft::fb::lake_stream::sm_raft as fb;
    use crate::peer::client::PeerClientPool;
    use crate::peer::codec::encode_propose_cmd_resp;

    /// P2-2 regression: when peer 1 returns a `LeaderHint(peer2)` and peer 2
    /// returns `ProposeCmdResp { ok: false, error_msg }`, `propose_via_peer`
    /// must return peer 2's exact error message immediately with 1 hint RPC.
    #[tokio::test]
    async fn propose_via_peer_propagates_error_from_leader_hint_hop() {
        let l1 = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr1 = l1.local_addr().unwrap().to_string();
        let l2 = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr2 = l2.local_addr().unwrap().to_string();

        let peer2_hits = Arc::new(AtomicUsize::new(0));
        let peer2_hits_srv = Arc::clone(&peer2_hits);

        let addr2_for_hint = addr2.clone();
        let t1 = tokio::spawn(async move {
            let (sock, _) = l1.accept().await.unwrap();
            let (r, w) = sock.into_split();
            let mut fr = FramedRead::new(r, LengthDelimitedCodec::new());
            let mut fw = FramedWrite::new(w, LengthDelimitedCodec::new());
            if let Some(Ok(buf)) = fr.next().await {
                let env = flatbuffers::root::<fb::PeerEnvelope>(&buf).unwrap();
                let resp = encode_propose_cmd_resp(
                    env.peer_req_id(),
                    false,
                    None,
                    Some(&addr2_for_hint),
                    0,
                    None,
                );
                let _ = fw.send(resp).await;
            }
        });

        let t2 = tokio::spawn(async move {
            let (sock, _) = l2.accept().await.unwrap();
            let (r, w) = sock.into_split();
            let mut fr = FramedRead::new(r, LengthDelimitedCodec::new());
            let mut fw = FramedWrite::new(w, LengthDelimitedCodec::new());
            if let Some(Ok(buf)) = fr.next().await {
                peer2_hits_srv.fetch_add(1, Ordering::Relaxed);
                let env = flatbuffers::root::<fb::PeerEnvelope>(&buf).unwrap();
                let resp = encode_propose_cmd_resp(
                    env.peer_req_id(),
                    false,
                    None,
                    None,
                    0,
                    Some("deterministic reject from hinted leader"),
                );
                let _ = fw.send(resp).await;
            }
        });

        let pool = PeerClientPool::new(Duration::from_secs(2));
        let err = RaftMetadataBackend::propose_via_peer(
            &pool,
            "127.0.0.1:1",
            &addr1,
            1,
            b"dummy-cmd",
            Duration::from_secs(2),
        )
        .await
        .expect_err("hinted peer error must propagate");
        assert!(
            err.to_string()
                .contains("deterministic reject from hinted leader"),
            "expected exact hinted peer error, got: {err}"
        );
        assert_eq!(peer2_hits.load(Ordering::Relaxed), 1);

        let _ = t1.await;
        let _ = t2.await;
    }

    /// Deterministic regression for `4c6386a8`: when a Raft Leader has live
    /// quorum but no fresh quorum acknowledgement (e.g., immediately after
    /// leader election before the first heartbeat ack, or after lease expiry
    /// with periodic heartbeats suppressed), `ReadPolicy::LeaseRead` fails
    /// immediately with `QuorumNotEnough`, whereas `ensure_linearizable_lease`
    /// broadcasts an on-demand fallback heartbeat, recovers, and still fails
    /// closed within `min(leader_lease, request_timeout)` once quorum is lost.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn lease_read_fallback_recovers_stale_quorum_ack_and_fails_closed_boundedly() {
        use common::config::{
            MetadataBackendKind, RaftConfig, RaftPeerConfig, StreamManagerConfig,
        };
        use common::types::{ExtentPolicy, StorageClass, TimestampType};
        use openraft::errors::{LinearizableReadError, RaftError};
        use openraft::raft::ReadPolicy;
        use tempfile::TempDir;

        use crate::{StreamManager, StreamManagerListeners};

        let dirs = [
            TempDir::new().unwrap(),
            TempDir::new().unwrap(),
            TempDir::new().unwrap(),
        ];
        let mut rpc_listeners = Vec::new();
        let mut peer_listeners = Vec::new();
        let mut peers = Vec::new();
        for node_id in 1..=3u64 {
            let rpc_l = TcpListener::bind("127.0.0.1:0").await.unwrap();
            let peer_l = TcpListener::bind("127.0.0.1:0").await.unwrap();
            let rpc_port = rpc_l.local_addr().unwrap().port();
            let peer_port = peer_l.local_addr().unwrap().port();
            peers.push(RaftPeerConfig {
                node_id,
                raft_addr: format!("127.0.0.1:{peer_port}"),
                rpc_addr: format!("127.0.0.1:{rpc_port}"),
            });
            rpc_listeners.push((rpc_port, rpc_l));
            peer_listeners.push((peer_port, peer_l));
        }

        let election_max_ms = 200u64;
        let request_timeout_ms = 500u64;
        let mut sms = Vec::new();
        for (i, dir) in dirs.iter().enumerate() {
            let node_id = (i + 1) as u64;
            let (rpc_port, rpc_l) = rpc_listeners.remove(0);
            let (peer_port, peer_l) = peer_listeners.remove(0);
            let cfg = StreamManagerConfig {
                bind_ip: "127.0.0.1".into(),
                port: rpc_port,
                advertise_ip: "127.0.0.1".into(),
                metadata_backend: MetadataBackendKind::Raft,
                request_timeout_ms,
                controller_interval_ms: 5_000,
                raft: RaftConfig {
                    raft_node_id: node_id,
                    raft_port: peer_port,
                    raft_data_dir: dir.path().to_string_lossy().to_string(),
                    raft_peers: peers.clone(),
                    raft_heartbeat_interval_ms: 50,
                    raft_election_timeout_min_ms: 120,
                    raft_election_timeout_max_ms: election_max_ms,
                    raft_snapshot_logs_threshold: 100,
                },
                ..StreamManagerConfig::default()
            };
            let sm = StreamManager::start_with_listeners(
                cfg,
                StreamManagerListeners {
                    rpc: Some(rpc_l),
                    peer: Some(peer_l),
                    health: None,
                },
            )
            .await;
            sms.push(sm);
        }

        // Wait for a Raft leader to be elected.
        let elect_deadline = tokio::time::Instant::now() + Duration::from_secs(10);
        let leader_idx = loop {
            if let Some(idx) = sms.iter().position(|sm| {
                sm.metadata_store()
                    .raft_backend()
                    .unwrap()
                    .is_local_leader()
            }) {
                break idx;
            }
            assert!(
                tokio::time::Instant::now() < elect_deadline,
                "timed out waiting for 3-node Raft leader election"
            );
            tokio::time::sleep(Duration::from_millis(20)).await;
        };

        let leader_sm = sms.remove(leader_idx);
        let leader_raft = leader_sm.metadata_store().raft_backend().unwrap();

        // Persist a stream so we can verify real linearizable reads.
        let (sid, _) = leader_raft
            .create_stream(
                "lease-fallback-stream",
                1,
                StorageClass::Memory,
                TimestampType::LogAppendTime,
                ExtentPolicy::default(),
                0,
            )
            .await
            .expect("create_stream on Raft leader");

        // Disable automatic elections on followers and periodic heartbeats on
        // the leader, then let `leader_lease` (`election_timeout_max = 200ms`)
        // expire while keeping both followers alive and reachable.
        for follower in &sms {
            follower
                .metadata_store()
                .raft_backend()
                .unwrap()
                .raft()
                .runtime_config()
                .elect(false);
        }
        leader_raft.raft().runtime_config().heartbeat(false);
        tokio::time::sleep(Duration::from_millis(election_max_ms + 60)).await;

        // 1. Confirm the stale-quorum-ack condition deterministically fails
        //    under `ReadPolicy::LeaseRead` with `QuorumNotEnough`.
        let legacy_err = leader_raft
            .raft()
            .get_local_read_linearizer(ReadPolicy::LeaseRead)
            .await
            .expect_err("ReadPolicy::LeaseRead must fail with QuorumNotEnough on stale lease");
        assert!(
            matches!(
                legacy_err,
                RaftError::APIError(LinearizableReadError::QuorumNotEnough(_))
            ),
            "expected QuorumNotEnough from ReadPolicy::LeaseRead, got: {legacy_err:?}"
        );

        // 2. Confirm `ensure_linearizable_lease` broadcasts an on-demand
        //    fallback heartbeat, obtains a quorum ack, and serves the read.
        let row = leader_raft
            .get_stream(sid)
            .await
            .expect("ensure_linearizable_lease must recover via fallback heartbeat")
            .expect("stream must exist");
        assert_eq!(row.stream_name, "lease-fallback-stream");

        // 3. Stop both followers (quorum lost), let the refreshed lease expire,
        //    and verify linearizable lease read fails closed boundedly.
        for follower in sms {
            follower.stop().await;
        }
        tokio::time::sleep(Duration::from_millis(election_max_ms + 60)).await;

        let t0 = std::time::Instant::now();
        let err = leader_raft
            .get_stream(sid)
            .await
            .expect_err("isolated leader without quorum must fail closed");
        let elapsed = t0.elapsed();
        assert!(
            err.to_string().contains("Raft lease read failed"),
            "unexpected error on quorum loss: {err}"
        );
        assert!(
            elapsed < Duration::from_millis(request_timeout_ms + 500),
            "quorum-loss lease read must fail boundedly, took {elapsed:?}"
        );

        leader_sm.stop().await;
    }
}
