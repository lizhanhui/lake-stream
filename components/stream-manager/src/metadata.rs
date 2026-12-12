mod discovery;
mod epoch_seal;
mod epoch_transition;
mod extent_lifecycle;
mod node_metrics_and_lease;
mod nodes;
mod progress_flush_and_gc;
mod streams;

use common::errors::{DatabaseSnafu, InternalSnafu, MigrationSnafu, StorageError};
use common::types::{
    Epoch, ExtentId, ExtentInfo, ExtentState, NodeState, Offset, StorageClass, StreamId,
    TimestampType,
};
use log::info;
use snafu::ResultExt;
use sqlx::mysql::{MySqlConnectOptions, MySqlPoolOptions};
use sqlx::{MySqlPool, Row};

mod embedded {
    use refinery::embed_migrations;
    embed_migrations!("./migrations");
}

/// A row from the `stream` table.
#[derive(Debug, Clone)]
pub struct StreamRow {
    pub stream_id: StreamId,
    pub stream_name: String,
    pub replication_factor: u8,
    pub min_extent_capacity: u32,
    pub max_extent_capacity: u32,
    pub cache_extents: u16,
    pub extent_growth_factor: u8,
    pub enable_extent_pool: bool,
    pub storage_class: StorageClass,
    pub timestamp_type: TimestampType,
    pub trim_offset: u64,
}

/// Summary counters returned by a single metadata retention GC pass (`CARBON-015`).
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct MetadataGcStats {
    pub extents_pruned: u64,
    pub replicas_pruned: u64,
    pub streams_trimmed: u64,
}

/// Point-in-time cluster metadata inventory snapshot for StreamManager metrics (`CARBON-015`).
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct ClusterInventorySnapshot {
    pub nodes_alive: u64,
    pub nodes_draining: u64,
    pub nodes_dead: u64,
    pub streams_total: u64,
    pub extents_mutable: u64,
    pub extents_immutable: u64,
    pub extents_flushed: u64,
}

/// Summary of a stream that currently has no `Active` extent, used by
/// `heartbeat_checker` to distinguish SM-fenced `SealedOnly` epochs from
/// healthy Primary backpressure `SealedOnly` streams.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct SealedOnlyStreamInfo {
    pub stream_id: StreamId,
    pub epoch: Epoch,
    pub replication_factor: u8,
    /// `true` iff StreamManager explicitly fenced this epoch via `seal_epoch_only`
    /// (e.g. `IsolateMode::Panic`), so reopening cannot resume in-place.
    pub epoch_sealed: bool,
    /// `true` iff this is an S3 stream with at least one unflushed `Sealed` extent.
    pub has_immutable_s3: bool,
    /// Seconds elapsed since the stream's latest extent seal/flush activity (or
    /// `stream.updated_at` if no extents exist).
    pub last_activity_age_secs: i64,
}

/// A row from the `extent` table.
#[derive(Debug, Clone)]
pub struct ExtentRow {
    pub extent_id: ExtentId,
    pub stream_id: StreamId,
    pub start_offset: u64,
    pub end_offset: u64,
    pub first_timestamp_ms: u64,
    pub max_timestamp_ms: u64,
    pub state: ExtentState,
    pub epoch: Epoch,
    pub s3_key: Option<String>,
}

/// Kind of an `epoch_transition` row (stored TINYINT, see V1 schema).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TransitionKind {
    /// Create a successor extent at `epoch + 1` (also used for initial creation,
    /// where `prev_extent_id IS NULL` and Phase 2 is `NotApplicable`).
    Advance,
    /// Seal `epoch` in place (`SealedOnly`): no successor extent is allocated.
    SealOnly,
}

impl TransitionKind {
    pub fn as_u8(self) -> u8 {
        match self {
            Self::Advance => 0,
            Self::SealOnly => 1,
        }
    }

    pub fn from_u8(v: u8) -> Option<Self> {
        match v {
            0 => Some(Self::Advance),
            1 => Some(Self::SealOnly),
            _ => None,
        }
    }
}

/// Activation axis of an epoch transition: whether the successor extent is
/// registered on all replicas and visible to clients.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ActivationState {
    NotApplicable,
    Allocated,
    Registering,
    RegisterFailed,
    Ready,
    Superseded,
}

impl ActivationState {
    pub fn as_u8(self) -> u8 {
        match self {
            Self::NotApplicable => 0,
            Self::Allocated => 1,
            Self::Registering => 2,
            Self::RegisterFailed => 3,
            Self::Ready => 4,
            Self::Superseded => 5,
        }
    }

    pub fn from_u8(v: u8) -> Option<Self> {
        match v {
            0 => Some(Self::NotApplicable),
            1 => Some(Self::Allocated),
            2 => Some(Self::Registering),
            3 => Some(Self::RegisterFailed),
            4 => Some(Self::Ready),
            5 => Some(Self::Superseded),
            _ => None,
        }
    }
}

/// Phase 2 axis of an epoch transition: whether `SealExtentNodeCommit` has been
/// delivered for the sealed predecessor extent.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Phase2State {
    NotApplicable,
    Pending,
    Committed,
}

impl Phase2State {
    pub fn as_u8(self) -> u8 {
        match self {
            Self::NotApplicable => 0,
            Self::Pending => 1,
            Self::Committed => 2,
        }
    }

    pub fn from_u8(v: u8) -> Option<Self> {
        match v {
            0 => Some(Self::NotApplicable),
            1 => Some(Self::Pending),
            2 => Some(Self::Committed),
            _ => None,
        }
    }
}

/// Which axis of an epoch transition changed.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TransitionAxis {
    Activation,
    Phase2,
}

impl TransitionAxis {
    pub fn as_u8(self) -> u8 {
        match self {
            Self::Activation => 0,
            Self::Phase2 => 1,
        }
    }

    pub fn from_u8(v: u8) -> Option<Self> {
        match v {
            0 => Some(Self::Activation),
            1 => Some(Self::Phase2),
            _ => None,
        }
    }
}

/// Legal activation transitions. `Ready`/`Superseded`/`NotApplicable` are terminal
/// on this axis; `Ready` is only reachable from `Registering` (a claimed
/// registration attempt), never directly from `Allocated`.
pub fn can_transition_activation(from: ActivationState, to: ActivationState) -> bool {
    use ActivationState::*;
    matches!(
        (from, to),
        (Allocated, Registering)
            | (Allocated, Superseded)
            | (Registering, Ready)
            | (Registering, RegisterFailed)
            | (Registering, Superseded)
            | (RegisterFailed, Registering)
            | (RegisterFailed, Superseded)
    )
}

/// Legal Phase 2 transitions: `Pending -> Committed` only.
pub fn can_transition_phase2(from: Phase2State, to: Phase2State) -> bool {
    matches!((from, to), (Phase2State::Pending, Phase2State::Committed))
}

/// Raw-value dispatch over both axes (unknown stored values are never legal).
pub fn can_transition(axis: TransitionAxis, from: u8, to: u8) -> bool {
    match axis {
        TransitionAxis::Activation => {
            match (ActivationState::from_u8(from), ActivationState::from_u8(to)) {
                (Some(f), Some(t)) => can_transition_activation(f, t),
                _ => false,
            }
        }
        TransitionAxis::Phase2 => match (Phase2State::from_u8(from), Phase2State::from_u8(to)) {
            (Some(f), Some(t)) => can_transition_phase2(f, t),
            _ => false,
        },
    }
}

/// A row from the `epoch_transition` table plus derived `updated_age_secs`.
#[derive(Debug, Clone)]
pub struct EpochTransitionRow {
    pub id: u64,
    pub stream_id: StreamId,
    pub epoch: Epoch,
    pub kind: TransitionKind,
    pub prev_extent_id: Option<ExtentId>,
    pub prev_start_offset: Option<u64>,
    pub prev_end_offset: Option<u64>,
    pub new_extent_id: Option<ExtentId>,
    pub activation: ActivationState,
    pub phase2: Phase2State,
    pub register_attempts: u32,
    pub phase2_attempts: u32,
    pub last_error: Option<String>,
    pub owner: Option<String>,
    pub version: u32,
    /// CAS guard for the activation axis only. Phase 2 updates never bump it,
    /// so a Phase 2 CAS cannot invalidate an in-flight registration claim.
    pub activation_version: u32,
    /// CAS guard for the Phase 2 axis only.
    pub phase2_version: u32,
    pub updated_age_secs: i64,
    pub updated_age_ms: i64,
    /// Age since the transition row was created (`created_at`), used for the
    /// initial allocation grace window before superseding a freshly allocated
    /// epoch.
    pub created_age_ms: i64,
    /// Age of the active registration claim (`lease_updated_at`). Updated only
    /// on transition into `Registering` (never on Phase 2 or `RegisterFailed`),
    /// so it tracks the registration lease age without resetting on failure.
    pub lease_age_ms: i64,
}

impl EpochTransitionRow {
    /// Terminal iff activation is Ready/Superseded/NotApplicable and Phase 2 is
    /// Committed/NotApplicable.
    pub fn is_terminal(&self) -> bool {
        matches!(
            self.activation,
            ActivationState::Ready | ActivationState::Superseded | ActivationState::NotApplicable
        ) && matches!(
            self.phase2,
            Phase2State::Committed | Phase2State::NotApplicable
        )
    }

    /// Whether the successor extent of this transition is visible to clients.
    pub fn is_ready(&self) -> bool {
        self.activation == ActivationState::Ready
    }
}

/// A row from the `epoch_transition_event` table (append-only diagnosis log).
#[derive(Debug, Clone)]
pub struct EpochTransitionEventRow {
    pub axis: TransitionAxis,
    pub from_state: u8,
    pub to_state: u8,
    pub reason: Option<String>,
    pub actor: Option<String>,
    pub created_age_secs: i64,
}

/// Result of resolving a target millisecond timestamp against StreamManager metadata.
#[derive(Debug, Clone)]
pub struct SeekTimestampDbResult {
    pub trim_offset: u64,
    pub exact_match: Option<(Offset, Option<u64>)>,
    pub extents: Vec<ExtentInfo>,
}

/// A sealed extent that has been stuck past the staleness threshold.
#[derive(Debug, Clone)]
pub struct StaleExtentRow {
    pub stream_id: StreamId,
    pub extent_id: ExtentId,
    pub epoch: Epoch,
    pub start_offset: u64,
    pub end_offset: u64,
}

/// A row from the `stream_replica` table (keyed by stream_id + epoch).
#[derive(Debug, Clone)]
pub struct StreamReplicaRow {
    pub stream_id: StreamId,
    pub epoch: Epoch,
    pub node_addr: String,
    pub role: u8,
}

/// Result of an atomic epoch-bump + seal + successor allocation transaction.
#[derive(Debug, Clone)]
pub enum EpochSealResult {
    /// The stream advanced atomically from `expected_epoch` to `new_epoch`, the
    /// target extent was sealed (clamped >= any already-Flushed S3 offset), and
    /// a new active extent + replica set were created.
    Sealed {
        new_epoch: Epoch,
        new_extent_id: ExtentId,
        effective_sealed_extent_id: ExtentId,
        effective_end_offset: u64,
    },
    /// Another caller already advanced the stream past `expected_epoch`.
    EpochAlreadyAdvanced {
        current_epoch: Epoch,
        primary_addr: String,
    },
    /// Only returned by `bump_epoch_if_unready` when the target epoch's
    /// transition already reached activation `Ready` (or no live transition
    /// exists) before the transaction locked the stream.
    ExtentAlreadyReady,
}

/// A row from the `node` table.
#[derive(Debug, Clone)]
pub struct NodeRow {
    pub node_id: String,
    pub addr: String,
    pub heartbeat_interval_ms: i32,
    pub state: NodeState,
    pub availability_zone: String,
    pub placement_group: String,
    /// Current registration incarnation (populated by `get_alive_nodes`, 0 otherwise).
    pub incarnation_id: u64,
    /// Last heartbeat timestamp in Unix milliseconds from MySQL (populated by `get_alive_nodes`, 0 otherwise).
    pub last_heartbeat_ms: i64,
}

/// Cluster-wide S3 rolling-update / drain safety snapshot (`CARBON-009`).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct DrainSafetyStatus {
    /// Non-empty `Sealed` S3 extents that would have `<= 1` alive matching-incarnation
    /// replica (or `0` when excluding a target node), making another pod disruption unsafe.
    pub at_risk_sealed_s3_extents: u64,
    /// `Active` S3 extents that are unready (activation != Ready) or have fewer than
    /// write quorum (`RF/2 + 1`) alive matching-incarnation replicas.
    pub under_replicated_active_s3_extents: u64,
}

impl DrainSafetyStatus {
    pub fn is_safe(&self) -> bool {
        self.at_risk_sealed_s3_extents == 0 && self.under_replicated_active_s3_extents == 0
    }
}

/// Per-connection prepared-statement LRU cap for `sqlx::MySqlPool`.
///
/// OceanBase (MySQL-compatible mode) defaults to `open_cursors = 50` per session
/// and counts every server-side `COM_STMT_PREPARE` against that limit, whereas
/// `sqlx-mysql` defaults to `statement_cache_capacity = 100`. Capping the LRU at
/// `32` guarantees at most `33` open cursors per connection (leaving headroom for
/// internal / one-shot queries without requiring tenant-level DBA tuning) while
/// keeping hot steady-state queries cached.
pub const MYSQL_STATEMENT_CACHE_CAPACITY: usize = 32;

/// MySQL-backed metadata store for StreamManager.
#[derive(Clone)]
pub struct MetadataStore {
    pool: MySqlPool,
    /// MySQL URL retained for Refinery migrations (which uses mysql_async, not sqlx).
    url: String,
}

impl MetadataStore {
    /// Connect to MySQL with the default pool size (32) and return a MetadataStore.
    pub async fn connect(url: &str) -> Result<Self, StorageError> {
        Self::connect_with_max_connections(url, 32).await
    }

    /// Connect to MySQL with an explicit `max_connections` pool limit (#11).
    pub async fn connect_with_max_connections(
        url: &str,
        max_connections: u32,
    ) -> Result<Self, StorageError> {
        // MySQL servers with binary collation (e.g. utf8mb4_0900_bin) return
        // VARCHAR columns as VARBINARY, which sqlx cannot decode into Rust
        // String. Append charset to URL and set on options for belt-and-suspenders.
        let sqlx_url = if url.contains('?') {
            format!("{url}&charset=utf8mb4")
        } else {
            format!("{url}?charset=utf8mb4")
        };
        let options: MySqlConnectOptions = sqlx_url.parse().map_err(|e| {
            InternalSnafu {
                message: format!("parse MySQL URL: {e}"),
            }
            .build()
        })?;
        let options = options
            .charset("utf8mb4")
            .statement_cache_capacity(MYSQL_STATEMENT_CACHE_CAPACITY);

        let pool = MySqlPoolOptions::new()
            .max_connections(max_connections.max(1))
            .connect_with(options)
            .await
            .context(DatabaseSnafu {
                message: "MySQL connect",
            })?;
        Ok(Self {
            pool,
            // Store the base URL (without charset) for Refinery migrations
            // (mysql_async doesn't support the charset URL parameter).
            url: url.to_string(),
        })
    }

    /// Run Refinery migrations against the database under a MySQL advisory lock
    /// (`GET_LOCK('lake_stream_migrate', 30)`) so concurrent multi-replica SM
    /// startups never race on DDL (#18).
    ///
    /// Refinery uses `mysql_async` under the hood (separate from the sqlx pool).
    /// It creates a `refinery_schema_history` table to track applied migrations
    /// and only runs new ones.
    pub async fn migrate(&self) -> Result<(), StorageError> {
        let mut lock_conn = self.pool.acquire().await.context(DatabaseSnafu {
            message: "acquire connection for migration lock",
        })?;
        let lock_row = sqlx::query("SELECT GET_LOCK('lake_stream_migrate', 30) AS acquired")
            .fetch_one(&mut *lock_conn)
            .await
            .context(DatabaseSnafu {
                message: "acquire MySQL migration advisory lock",
            })?;
        let acquired = lock_row
            .try_get::<Option<i64>, _>("acquired")
            .ok()
            .flatten()
            .unwrap_or(0);
        if acquired != 1 {
            return MigrationSnafu {
                message: "timed out waiting for MySQL advisory lock 'lake_stream_migrate'",
            }
            .fail();
        }

        let migrate_result = async {
            let opts = mysql_async::Opts::from_url(&self.url).map_err(|e| {
                MigrationSnafu {
                    message: format!("parse mysql url: {e}"),
                }
                .build()
            })?;
            let mut pool = mysql_async::Pool::new(opts);
            let run_res = embedded::migrations::runner()
                .run_async(&mut pool)
                .await
                .map_err(|e| {
                    MigrationSnafu {
                        message: format!("migration: {e}"),
                    }
                    .build()
                });
            let _ = pool.disconnect().await;
            run_res?;
            Ok::<(), StorageError>(())
        }
        .await;

        let _ = sqlx::query("SELECT RELEASE_LOCK('lake_stream_migrate')")
            .execute(&mut *lock_conn)
            .await;

        migrate_result?;
        info!("database migrations applied");
        Ok(())
    }

    /// Lightweight MySQL connectivity check for StreamManager `/readyz` (`CARBON-009`).
    pub async fn ping(&self) -> Result<(), StorageError> {
        sqlx::query("SELECT 1")
            .fetch_one(&self.pool)
            .await
            .context(DatabaseSnafu {
                message: "MySQL ping",
            })?;
        Ok(())
    }

    /// Evaluate whether the cluster can safely undergo a rolling pod restart or
    /// node drain without endangering the last in-memory copy of S3 stream data (`CARBON-009`).
    ///
    /// - When `exclude_node_id` is `None` (used by ExtentNode `/readyz` during StatefulSet
    ///   rolling updates): checks whether any non-empty `Sealed` S3 extent has `<= 1` alive
    ///   matching-incarnation replica (meaning a single node holds the sole surviving RAM copy
    ///   while flushing to S3) or any `Active` S3 extent is unready / below write quorum.
    /// - When `exclude_node_id` is `Some(node_id)` (used by `preStop` / operator drain check):
    ///   checks whether stopping `node_id` would leave any non-empty `Sealed` S3 extent with
    ///   `0` alive copies or any `Active` S3 extent below write quorum.
    pub async fn get_cluster_drain_safety(
        &self,
        exclude_node_id: Option<&str>,
    ) -> Result<DrainSafetyStatus, StorageError> {
        let exclude = exclude_node_id.unwrap_or("");
        let sealed_threshold: i64 = if exclude.is_empty() { 1 } else { 0 };

        let sealed_row = sqlx::query(
            "SELECT COUNT(*) AS cnt FROM ( \
               SELECT e.stream_id, e.extent_id, \
                      COALESCE(SUM(CASE \
                        WHEN n.state = ? \
                         AND (r.node_incarnation = 0 OR r.node_incarnation = n.incarnation_id) \
                         AND (? = '' OR n.node_id != ?) \
                        THEN 1 ELSE 0 END), 0) AS alive_copies \
               FROM extent e \
               INNER JOIN stream s ON e.stream_id = s.stream_id \
               LEFT JOIN stream_replica r ON e.stream_id = r.stream_id AND e.epoch = r.epoch \
               LEFT JOIN node n ON r.node_addr = n.addr AND n.state = ? \
               WHERE s.storage_class = 0 \
                 AND e.state = ? \
                 AND e.start_offset < e.end_offset \
               GROUP BY e.stream_id, e.extent_id \
               HAVING alive_copies <= ? \
             ) AS at_risk",
        )
        .bind(NodeState::Alive.as_u8())
        .bind(exclude)
        .bind(exclude)
        .bind(NodeState::Alive.as_u8())
        .bind(ExtentState::Immutable.as_u8())
        .bind(sealed_threshold)
        .fetch_one(&self.pool)
        .await
        .context(DatabaseSnafu {
            message: "get_cluster_drain_safety (sealed)",
        })?;
        let at_risk_sealed_s3_extents = sealed_row.get::<i64, _>("cnt").max(0) as u64;

        let active_row = sqlx::query(
            "SELECT COUNT(*) AS cnt FROM ( \
               SELECT e.stream_id, e.extent_id, e.epoch, s.replication_factor, \
                      COALESCE(SUM(CASE \
                        WHEN n.state = ? \
                         AND (r.node_incarnation = 0 OR r.node_incarnation = n.incarnation_id) \
                         AND (? = '' OR n.node_id != ?) \
                        THEN 1 ELSE 0 END), 0) AS alive_copies \
               FROM extent e \
               INNER JOIN stream s ON e.stream_id = s.stream_id \
               LEFT JOIN stream_replica r ON e.stream_id = r.stream_id AND e.epoch = r.epoch \
               LEFT JOIN node n ON r.node_addr = n.addr AND n.state = ? \
               WHERE s.storage_class = 0 \
                 AND e.state = ? \
               GROUP BY e.stream_id, e.extent_id, e.epoch, s.replication_factor \
               HAVING NOT EXISTS ( \
                        SELECT 1 FROM epoch_transition t \
                        WHERE t.stream_id = e.stream_id AND t.epoch = e.epoch \
                          AND t.kind = 0 AND t.activation_state = 4) \
                   OR (s.replication_factor >= 2 AND alive_copies < FLOOR(s.replication_factor / 2) + 1) \
             ) AS degraded",
        )
        .bind(NodeState::Alive.as_u8())
        .bind(exclude)
        .bind(exclude)
        .bind(NodeState::Alive.as_u8())
        .bind(ExtentState::Mutable.as_u8())
        .fetch_one(&self.pool)
        .await
        .context(DatabaseSnafu {
            message: "get_cluster_drain_safety (active)",
        })?;
        let under_replicated_active_s3_extents = active_row.get::<i64, _>("cnt").max(0) as u64;

        Ok(DrainSafetyStatus {
            at_risk_sealed_s3_extents,
            under_replicated_active_s3_extents,
        })
    }
}
