mod discovery;
mod epoch_seal;
mod epoch_transition;
mod extent_lifecycle;
mod node_metrics_and_lease;
mod nodes;
mod progress_flush_and_gc;
mod schedule;
mod streams;

use common::errors::{InternalSnafu, MigrationSnafu, StorageError};
use common::types::{ExtentState, NodeState};
use log::info;
use snafu::ResultExt;
use sqlx::mysql::{MySqlConnectOptions, MySqlPoolOptions};
use sqlx::{MySqlPool, Row};

/// Manager-local SQLx-to-`StorageError::Database` adapter so `common` stays driver-free.
pub(super) struct DatabaseSnafu<M> {
    pub(super) message: M,
}

impl<M: Into<String>> snafu::IntoError<StorageError> for DatabaseSnafu<M> {
    type Source = sqlx::Error;

    #[track_caller]
    fn into_error(self, source: Self::Source) -> StorageError {
        common::errors::DatabaseSnafu {
            message: self.message.into(),
            detail: source.to_string(),
        }
        .build()
    }
}

use crate::metadata::types::{
    ActivationState, AllocatedTransition, AllocationSnapshot, ClusterInventorySnapshot,
    DrainSafetyStatus, EpochBootstrap, EpochSealResult, EpochTransitionEventRow,
    EpochTransitionRow, ExtentRow, InitialActivation, InitialExtentAllocation, LeaderEndpoint,
    MYSQL_STATEMENT_CACHE_CAPACITY, MetadataGcStats, NodeRow, Phase2State, SealContext,
    SealedOnlyStreamInfo, SeekTimestampDbResult, StaleExtentRow, StreamCleanupTargets,
    StreamReplicaRow, StreamRow, TransitionAxis, TransitionKind, can_transition_activation,
    can_transition_phase2,
};

mod embedded {
    use refinery::embed_migrations;
    embed_migrations!("./migrations");
}

/// MySQL / OceanBase (MySQL-compatible mode) metadata backend for `StreamManager`.
#[derive(Clone)]
pub struct MySqlMetadataBackend {
    pool: MySqlPool,
    /// MySQL URL retained for Refinery migrations (which uses `mysql_async`, not `sqlx`).
    url: String,
}

impl MySqlMetadataBackend {
    /// Connect to MySQL with the default pool size (32).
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
               WHERE s.storage_class IN (1, 2) \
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
               WHERE s.storage_class IN (1, 2) \
                 AND e.state = ? \
               GROUP BY e.stream_id, e.extent_id, e.epoch, s.replication_factor \
               HAVING NOT EXISTS ( \
                        SELECT 1 FROM epoch_transition t \
                        WHERE t.stream_id = e.stream_id AND t.epoch = e.epoch \
                          AND t.kind = 0 AND t.activation_state = ?) \
                   OR (s.replication_factor >= 2 AND alive_copies < FLOOR(s.replication_factor / 2) + 1) \
             ) AS degraded",
        )
        .bind(NodeState::Alive.as_u8())
        .bind(exclude)
        .bind(exclude)
        .bind(NodeState::Alive.as_u8())
        .bind(ExtentState::Mutable.as_u8())
        .bind(ActivationState::Ready.as_u8())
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
