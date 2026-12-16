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

use bytes::Bytes;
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
use openraft::{Config as OpenRaftConfig, Raft, SnapshotPolicy};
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
    RaftCommandData, RaftResponse, SmPeerNode, SmRaft, build_cmd_bump_epoch_and_seal_allocate,
    build_cmd_claim_activation, build_cmd_complete_phase2, build_cmd_create_stream,
    build_cmd_delete_stream, build_cmd_fail_activation, build_cmd_heartbeat_node,
    build_cmd_mark_node_alive_from_draining, build_cmd_mark_node_dead,
    build_cmd_mark_node_draining, build_cmd_mark_ready_if_current, build_cmd_note_phase2_failure,
    build_cmd_persist_node_metrics, build_cmd_prune_expired_metadata, build_cmd_reconcile_extents,
    build_cmd_record_extent_flushed, build_cmd_record_extent_progress_batch,
    build_cmd_record_extent_sealed, build_cmd_register_node, build_cmd_seal_epoch_only,
    build_cmd_supersede_activation,
};
use crate::metadata::types::{
    ActivationState, AllocationSnapshot, ClusterInventorySnapshot, DrainSafetyStatus,
    EpochSealResult, EpochTransitionEventRow, EpochTransitionRow, ExtentRow, LeaderEndpoint,
    MetadataGcStats, NodeRow, PreclaimedActivation, SealContext, SeekTimestampDbResult,
    StaleExtentRow, StreamReplicaRow, StreamRow, TransitionKind,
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
    snapshot_dir: PathBuf,
}

impl RaftMetadataBackend {
    /// Open RocksDB, construct `RocksLogStore` & `RocksStateMachine`, and start
    /// the embedded OpenRaft node.
    pub async fn start(
        config: &StreamManagerConfig,
        self_peer_addr: String,
        peer_client: PeerClientPool,
    ) -> Result<Arc<Self>, StorageError> {
        if config.raft_node_id == 0 {
            return InternalSnafu {
                message: "raft_node_id must be >= 1 when metadata_backend = \"raft\"",
            }
            .fail();
        }
        if config.raft_data_dir.is_empty() {
            return InternalSnafu {
                message: "raft_data_dir must be non-empty when metadata_backend = \"raft\"",
            }
            .fail();
        }
        config
            .rocksdb
            .validate()
            .map_err(|message| InternalSnafu { message }.build())?;

        let data_dir = PathBuf::from(&config.raft_data_dir);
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
            heartbeat_interval: config.raft_heartbeat_interval_ms.max(20),
            election_timeout_min: config.raft_election_timeout_min_ms.max(60),
            election_timeout_max: config
                .raft_election_timeout_max_ms
                .max(config.raft_election_timeout_min_ms + 50),
            snapshot_policy: SnapshotPolicy::LogsSinceLast(
                config.raft_snapshot_logs_threshold.max(100),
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

        let network = SmRaftNetworkFactory::new(peer_client.clone());
        let raft = Raft::new(
            config.raft_node_id,
            raft_cfg,
            network,
            log_store,
            state_machine,
        )
        .await
        .map_err(|e| {
            InternalSnafu {
                message: format!("start OpenRaft node {}: {e}", config.raft_node_id),
            }
            .build()
        })?;

        Ok(Arc::new(Self {
            node_id: config.raft_node_id,
            self_peer_addr,
            raft: Arc::new(raft),
            db,
            db_options,
            statistics_enabled,
            snapshot_lock,
            last_stamped_ms: Arc::new(AtomicU64::new(persisted_ms)),
            peer_client,
            request_timeout: Duration::from_millis(config.request_timeout_ms.max(500)),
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

    /// Ensure linearizable read freshness via OpenRaft `ReadPolicy::ReadIndex`
    /// (fresh quorum heartbeat round-trip) when running on the Leader.
    /// Used by `/readyz`, leadership renewal, drain-safety, and router self-hint
    /// checks that explicitly verify live quorum reachability.
    pub async fn ensure_linearizable(&self) -> Result<(), StorageError> {
        self.raft
            .ensure_linearizable(ReadPolicy::ReadIndex)
            .await
            .map(|_| ())
            .map_err(|e| {
                InternalSnafu {
                    message: format!("Raft ensure_linearizable failed: {e}"),
                }
                .build()
            })
    }

    /// Ensure linearizable read freshness via OpenRaft caller-side `ReadPolicy::LeaseRead`
    /// (`enable_local_lease_read = true`), avoiding per-read quorum network RTTs
    /// and `RaftCore` queue round-trips while the leader lease is valid, and
    /// falling back / failing closed automatically if the lease expires or
    /// leadership is lost.
    async fn ensure_linearizable_lease(&self) -> Result<(), StorageError> {
        let linearizer = self
            .raft
            .get_local_read_linearizer(ReadPolicy::LeaseRead)
            .await
            .map_err(|e| {
                InternalSnafu {
                    message: format!("Raft lease read failed: {e}"),
                }
                .build()
            })?;
        linearizer.await_ready(&self.raft).await.map_err(|e| {
            InternalSnafu {
                message: format!("Raft lease read apply wait failed: {e}"),
            }
            .build()
        })?;
        Ok(())
    }

    /// Execute a linearizable read on the Raft Leader using OpenRaft
    /// caller-side `ReadPolicy::LeaseRead`, failing closed if leadership or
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
        Ok(self
            .raft
            .ensure_linearizable(ReadPolicy::ReadIndex)
            .await
            .is_ok())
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
    ) -> Result<(StreamId, ExtentId), StorageError> {
        let (sid, eid, _) = self
            .create_stream_with_initial_extent_inner(
                name,
                replication_factor,
                storage_class,
                timestamp_type,
                policy,
                start_offset,
                nodes,
                epoch,
                None,
            )
            .await?;
        Ok((sid, eid))
    }

    #[allow(clippy::too_many_arguments)]
    pub async fn create_stream_with_initial_extent_claimed(
        &self,
        name: &str,
        replication_factor: u8,
        storage_class: StorageClass,
        timestamp_type: TimestampType,
        policy: ExtentPolicy,
        start_offset: u64,
        nodes: &[(String, u8)],
        epoch: Epoch,
        claim_owner: &str,
    ) -> Result<(StreamId, ExtentId, Option<EpochTransitionRow>), StorageError> {
        self.create_stream_with_initial_extent_inner(
            name,
            replication_factor,
            storage_class,
            timestamp_type,
            policy,
            start_offset,
            nodes,
            epoch,
            Some(claim_owner),
        )
        .await
    }

    #[allow(clippy::too_many_arguments)]
    async fn create_stream_with_initial_extent_inner(
        &self,
        name: &str,
        replication_factor: u8,
        storage_class: StorageClass,
        timestamp_type: TimestampType,
        policy: ExtentPolicy,
        start_offset: u64,
        nodes: &[(String, u8)],
        epoch: Epoch,
        claim_owner: Option<&str>,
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
            claim_owner,
        );
        self.propose(cmd).await?.into_error_or(|r| match r {
            RaftResponse::StreamCreated {
                stream_id,
                extent_id,
                claimed_transition,
            } => Ok((
                StreamId(stream_id),
                ExtentId(extent_id),
                claimed_transition.map(|w| (*w).into()),
            )),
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
        let cmd = build_cmd_register_node(
            self.stamp_now_ms(),
            node_id,
            addr,
            heartbeat_interval_ms,
            availability_zone,
            placement_group,
            incarnation_id,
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

    pub async fn mark_node_draining(&self, node_id: &str) -> Result<NodeRow, StorageError> {
        let cmd = build_cmd_mark_node_draining(self.stamp_now_ms(), node_id);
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
    ) -> Result<EpochSealResult, StorageError> {
        let (res, _) = self
            .bump_epoch_and_seal_allocate_inner(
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
                None,
            )
            .await?;
        Ok(res)
    }

    #[allow(clippy::too_many_arguments)]
    pub async fn bump_epoch_and_seal_allocate_claimed(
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
        claim_owner: &str,
    ) -> Result<(EpochSealResult, Option<PreclaimedActivation>), StorageError> {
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
            Some(claim_owner),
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
    ) -> Result<EpochSealResult, StorageError> {
        let (res, _) = self
            .bump_epoch_and_seal_allocate_inner(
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
                None,
            )
            .await?;
        Ok(res)
    }

    pub async fn bump_epoch_if_unready_claimed(
        &self,
        stream_id: StreamId,
        expected_epoch: Epoch,
        extent_id: ExtentId,
        start_offset: u64,
        nodes: &[(String, u8)],
        claim_owner: &str,
    ) -> Result<(EpochSealResult, Option<PreclaimedActivation>), StorageError> {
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
            Some(claim_owner),
        )
        .await
    }

    #[allow(clippy::too_many_arguments)]
    async fn bump_epoch_and_seal_allocate_inner(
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
        claim_owner: Option<&str>,
    ) -> Result<(EpochSealResult, Option<PreclaimedActivation>), StorageError> {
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
            claim_owner,
        );
        self.propose(cmd).await?.into_error_or(|r| match r {
            RaftResponse::EpochSeal(w) => Ok(w.into_result_and_claimed()),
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
    ) -> Result<(u64, u64, Option<Bytes>), StorageError> {
        self.read_linearizable(move |r| r.get_stream_epoch_bootstrap(stream_id))
            .await
    }

    pub async fn get_stream_timestamp_floor_and_trim(
        &self,
        stream_id: StreamId,
    ) -> Result<(u64, u64), StorageError> {
        let (ts, trim, _) = self.get_stream_epoch_bootstrap(stream_id).await?;
        Ok((ts, trim))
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

    pub async fn claim_activation(
        &self,
        row: &EpochTransitionRow,
        owner: &str,
    ) -> Result<Option<EpochTransitionRow>, StorageError> {
        let cmd = build_cmd_claim_activation(self.stamp_now_ms(), row, owner);
        self.propose(cmd).await?.into_error_or(|r| match r {
            RaftResponse::ClaimActivation(opt) => Ok(opt.map(|w| (*w).into())),
            other => Err(other),
        })
    }

    pub async fn fail_activation(
        &self,
        row: &EpochTransitionRow,
        error: &str,
        reason: &str,
        actor: &str,
    ) -> Result<bool, StorageError> {
        let cmd = build_cmd_fail_activation(self.stamp_now_ms(), row, error, reason, actor);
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

    pub async fn mark_extent_primary_ready(
        &self,
        stream_id: StreamId,
        extent_id: ExtentId,
    ) -> Result<(), StorageError> {
        let row = self
            .get_transition_by_new_extent(stream_id, extent_id)
            .await?
            .ok_or_else(|| {
                InternalSnafu {
                    message: format!(
                        "mark_extent_primary_ready: no epoch transition for stream {stream_id} extent {extent_id}"
                    ),
                }
                .build()
            })?;
        match row.activation {
            ActivationState::Ready => Ok(()),
            ActivationState::Registering => {
                if self.mark_ready_if_current(&row).await? {
                    return Ok(());
                }
                let fresh = self
                    .get_advance_transition(stream_id, row.epoch)
                    .await?
                    .ok_or_else(|| {
                        InternalSnafu {
                            message: format!(
                                "mark_extent_primary_ready: transition for stream {stream_id} epoch {} disappeared",
                                row.epoch
                            ),
                        }
                        .build()
                    })?;
                if fresh.is_ready() {
                    Ok(())
                } else {
                    Err(InternalSnafu {
                        message: format!(
                            "mark_extent_primary_ready: transition for stream {stream_id} epoch {} not current",
                            row.epoch
                        ),
                    }
                    .build())
                }
            }
            ActivationState::Allocated | ActivationState::RegisterFailed => {
                let claimed = self
                    .claim_activation(&row, "mark_extent_primary_ready")
                    .await?;
                match claimed {
                    Some(claimed) if self.mark_ready_if_current(&claimed).await? => Ok(()),
                    _ => {
                        let fresh = self
                            .get_advance_transition(stream_id, row.epoch)
                            .await?
                            .ok_or_else(|| {
                                InternalSnafu {
                                    message: format!(
                                        "mark_extent_primary_ready: transition for stream {stream_id} epoch {} disappeared",
                                        row.epoch
                                    ),
                                }
                                .build()
                            })?;
                        if fresh.is_ready() {
                            Ok(())
                        } else {
                            Err(InternalSnafu {
                                message: format!(
                                    "mark_extent_primary_ready: CAS miss for stream {stream_id} epoch {}",
                                    row.epoch
                                ),
                            }
                            .build())
                        }
                    }
                }
            }
            other => Err(InternalSnafu {
                message: format!(
                    "mark_extent_primary_ready: activation {other:?} for stream {stream_id} epoch {} extent {extent_id}",
                    row.epoch
                ),
            }
            .build()),
        }
    }

    pub async fn mark_extent_primary_ready_if_current(
        &self,
        stream_id: StreamId,
        extent_id: ExtentId,
        expected_epoch: Epoch,
    ) -> Result<bool, StorageError> {
        let Some(row) = self
            .get_advance_transition(stream_id, expected_epoch)
            .await?
        else {
            return Ok(false);
        };
        if row.new_extent_id.is_some_and(|e| e != extent_id) {
            return Ok(false);
        }
        match row.activation {
            ActivationState::Ready => Ok(self.get_stream_epoch(stream_id).await? == expected_epoch),
            ActivationState::Registering => self.mark_ready_if_current(&row).await,
            ActivationState::Allocated | ActivationState::RegisterFailed => {
                match self
                    .claim_activation(&row, "mark_extent_primary_ready_if_current")
                    .await?
                {
                    Some(claimed) => self.mark_ready_if_current(&claimed).await,
                    None => Ok(false),
                }
            }
            _ => Ok(false),
        }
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
}
