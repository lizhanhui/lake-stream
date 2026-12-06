use std::collections::HashMap;

use common::errors::{DatabaseSnafu, InternalSnafu, MigrationSnafu, StorageError};
use common::types::{
    Epoch, ExtentId, ExtentInfo, ExtentPolicy, ExtentProgressEntry, ExtentState, NodeDetail,
    NodeMetrics, NodeState, Offset, ReplicaDetail, StorageClass, StreamId, TimestampType,
};
use log::info;
use snafu::ResultExt;
use sqlx::mysql::{MySqlConnectOptions, MySqlPoolOptions};
use sqlx::{Acquire, MySqlPool, Row};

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
    pub extents_active: u64,
    pub extents_sealed: u64,
    pub extents_flushed: u64,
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
    pub primary_ready: bool,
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
    /// Only returned by `bump_epoch_if_unready` when the target extent already
    /// transitioned to `primary_ready = 1` before the transaction locked the stream.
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
    /// `Active` S3 extents that are unready (`primary_ready = 0`) or have fewer than
    /// write quorum (`RF/2 + 1`) alive matching-incarnation replicas.
    pub under_replicated_active_s3_extents: u64,
}

impl DrainSafetyStatus {
    pub fn is_safe(&self) -> bool {
        self.at_risk_sealed_s3_extents == 0 && self.under_replicated_active_s3_extents == 0
    }
}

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
        let options = options.charset("utf8mb4");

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
        .bind(ExtentState::Sealed.as_u8())
        .bind(sealed_threshold)
        .fetch_one(&self.pool)
        .await
        .context(DatabaseSnafu {
            message: "get_cluster_drain_safety (sealed)",
        })?;
        let at_risk_sealed_s3_extents = sealed_row.get::<i64, _>("cnt").max(0) as u64;

        let active_row = sqlx::query(
            "SELECT COUNT(*) AS cnt FROM ( \
               SELECT e.stream_id, e.extent_id, e.primary_ready, s.replication_factor, \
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
               GROUP BY e.stream_id, e.extent_id, e.primary_ready, s.replication_factor \
               HAVING e.primary_ready = 0 \
                   OR (s.replication_factor >= 2 AND alive_copies < FLOOR(s.replication_factor / 2) + 1) \
             ) AS degraded",
        )
        .bind(NodeState::Alive.as_u8())
        .bind(exclude)
        .bind(exclude)
        .bind(NodeState::Alive.as_u8())
        .bind(ExtentState::Active.as_u8())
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

    // ── Stream operations ──

    /// Atomically create a stream, initialize its sequence row, allocate its initial
    /// extent (extent_id = 1), and insert its initial replica set in a single MySQL
    /// transaction.
    ///
    /// If any step fails, the entire transaction rolls back so the unique stream
    /// name is never left orphaned without a usable initial extent.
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
        if nodes.is_empty() {
            return InternalSnafu {
                message: "create_stream_with_initial_extent: empty node list",
            }
            .fail();
        }

        let mut conn = self.pool.acquire().await.context(DatabaseSnafu {
            message: "acquire connection",
        })?;
        let mut tx = conn.begin().await.context(DatabaseSnafu {
            message: "begin transaction",
        })?;

        let result = sqlx::query(
            "INSERT INTO stream (stream_name, replication_factor, min_extent_capacity, max_extent_capacity, cache_extents, extent_growth_factor, enable_extent_pool, storage_class, timestamp_type, epoch) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
        )
        .bind(name)
        .bind(replication_factor)
        .bind(policy.min_capacity as i32)
        .bind(policy.max_capacity as i32)
        .bind(policy.cache)
        .bind(policy.scale_factor)
        .bind(u8::from(policy.enable_extent_pool))
        .bind(storage_class.as_u8())
        .bind(timestamp_type.as_u8())
        .bind(epoch.0 as i32)
        .execute(&mut *tx)
        .await
        .context(DatabaseSnafu { message: "create_stream" })?;

        let stream_id = StreamId(result.last_insert_id() as u32);
        let initial_extent_id = ExtentId(1);

        sqlx::query("INSERT INTO stream_sequence (stream_id, next_extent_id) VALUES (?, 1)")
            .bind(stream_id.0)
            .execute(&mut *tx)
            .await
            .context(DatabaseSnafu {
                message: "init stream_sequence",
            })?;

        sqlx::query(
            "INSERT INTO extent (stream_id, extent_id, start_offset, end_offset, state, epoch, primary_ready) VALUES (?, ?, ?, ?, ?, ?, 0)",
        )
        .bind(stream_id.0)
        .bind(initial_extent_id.0 as i64)
        .bind(start_offset as i64)
        .bind(start_offset as i64)
        .bind(ExtentState::Active.as_u8())
        .bind(epoch.0 as i32)
        .execute(&mut *tx)
        .await
        .context(DatabaseSnafu {
            message: "insert initial extent",
        })?;

        for (addr, role) in nodes {
            sqlx::query(
                "INSERT IGNORE INTO stream_replica (stream_id, epoch, node_addr, role, node_incarnation) \
                 VALUES (?, ?, ?, ?, COALESCE((SELECT incarnation_id FROM node WHERE addr = ? AND state = ? LIMIT 1), 0))",
            )
            .bind(stream_id.0)
            .bind(epoch.0 as i32)
            .bind(addr)
            .bind(*role)
            .bind(addr)
            .bind(NodeState::Alive.as_u8())
            .execute(&mut *tx)
            .await
            .context(DatabaseSnafu {
                message: "insert initial stream_replica",
            })?;
        }

        tx.commit()
            .await
            .context(DatabaseSnafu { message: "commit" })?;

        Ok((stream_id, initial_extent_id))
    }

    /// Delete a stream and all of its associated metadata in a single transaction.
    /// Used as compensating cleanup if initial Primary registration fails during
    /// `CreateStream`, so the stream name is not left reserved without a live Primary.
    pub async fn delete_stream(&self, stream_id: StreamId) -> Result<(), StorageError> {
        let mut conn = self.pool.acquire().await.context(DatabaseSnafu {
            message: "acquire connection",
        })?;
        let mut tx = conn.begin().await.context(DatabaseSnafu {
            message: "begin transaction",
        })?;

        sqlx::query("DELETE FROM stream_replica WHERE stream_id = ?")
            .bind(stream_id.0)
            .execute(&mut *tx)
            .await
            .context(DatabaseSnafu {
                message: "delete stream_replica",
            })?;
        sqlx::query("DELETE FROM extent WHERE stream_id = ?")
            .bind(stream_id.0)
            .execute(&mut *tx)
            .await
            .context(DatabaseSnafu {
                message: "delete extent",
            })?;
        sqlx::query("DELETE FROM stream_sequence WHERE stream_id = ?")
            .bind(stream_id.0)
            .execute(&mut *tx)
            .await
            .context(DatabaseSnafu {
                message: "delete stream_sequence",
            })?;
        sqlx::query("DELETE FROM stream WHERE stream_id = ?")
            .bind(stream_id.0)
            .execute(&mut *tx)
            .await
            .context(DatabaseSnafu {
                message: "delete stream",
            })?;

        tx.commit()
            .await
            .context(DatabaseSnafu { message: "commit" })?;
        Ok(())
    }

    /// Get a stream by ID.
    pub async fn get_stream(&self, id: StreamId) -> Result<Option<StreamRow>, StorageError> {
        let row = sqlx::query(
            "SELECT stream_id, stream_name, replication_factor, min_extent_capacity, max_extent_capacity, cache_extents, extent_growth_factor, enable_extent_pool, storage_class, timestamp_type, trim_offset FROM stream WHERE stream_id = ?",
        )
        .bind(id.0 as i64)
        .fetch_optional(&self.pool)
        .await
        .context(DatabaseSnafu { message: "get_stream" })?;

        Ok(row.map(|r| StreamRow {
            stream_id: StreamId(r.get::<u32, _>("stream_id")),
            stream_name: r.get("stream_name"),
            replication_factor: r.get::<u8, _>("replication_factor"),
            min_extent_capacity: r.get::<i32, _>("min_extent_capacity") as u32,
            max_extent_capacity: r.get::<i32, _>("max_extent_capacity") as u32,
            cache_extents: r.get::<u16, _>("cache_extents"),
            extent_growth_factor: r.get::<u8, _>("extent_growth_factor"),
            enable_extent_pool: r.get::<u8, _>("enable_extent_pool") != 0,
            storage_class: StorageClass::from_u8(r.get::<u8, _>("storage_class"))
                .unwrap_or(StorageClass::S3),
            timestamp_type: TimestampType::from_u8(r.get::<u8, _>("timestamp_type"))
                .unwrap_or(TimestampType::LogAppendTime),
            trim_offset: r.get::<u64, _>("trim_offset"),
        }))
    }

    /// Get a stream by name.
    pub async fn get_stream_by_name(&self, name: &str) -> Result<Option<StreamRow>, StorageError> {
        let row = sqlx::query(
            "SELECT stream_id, stream_name, replication_factor, min_extent_capacity, max_extent_capacity, cache_extents, extent_growth_factor, enable_extent_pool, storage_class, timestamp_type, trim_offset FROM stream WHERE stream_name = ?",
        )
        .bind(name)
        .fetch_optional(&self.pool)
        .await
        .context(DatabaseSnafu {
            message: "get_stream_by_name",
        })?;

        Ok(row.map(|r| StreamRow {
            stream_id: StreamId(r.get::<u32, _>("stream_id")),
            stream_name: r.get("stream_name"),
            replication_factor: r.get::<u8, _>("replication_factor"),
            min_extent_capacity: r.get::<i32, _>("min_extent_capacity") as u32,
            max_extent_capacity: r.get::<i32, _>("max_extent_capacity") as u32,
            cache_extents: r.get::<u16, _>("cache_extents"),
            extent_growth_factor: r.get::<u8, _>("extent_growth_factor"),
            enable_extent_pool: r.get::<u8, _>("enable_extent_pool") != 0,
            storage_class: StorageClass::from_u8(r.get::<u8, _>("storage_class"))
                .unwrap_or(StorageClass::S3),
            timestamp_type: TimestampType::from_u8(r.get::<u8, _>("timestamp_type"))
                .unwrap_or(TimestampType::LogAppendTime),
            trim_offset: r.get::<u64, _>("trim_offset"),
        }))
    }

    /// Get all streams that have at least one active extent.
    /// Used during SM startup reconciliation to discover streams that may have
    /// extents created autonomously by ENs during SM downtime.
    pub async fn get_streams_with_active_extents(
        &self,
    ) -> Result<Vec<(StreamId, Epoch)>, StorageError> {
        Ok(self
            .get_streams_with_active_extents_and_rf()
            .await?
            .into_iter()
            .map(|(sid, ep, _)| (sid, ep))
            .collect())
    }

    /// Get all streams that have at least one active extent, along with each
    /// stream's configured `replication_factor` in a single query (`R2-7`).
    pub async fn get_streams_with_active_extents_and_rf(
        &self,
    ) -> Result<Vec<(StreamId, Epoch, u8)>, StorageError> {
        let rows = sqlx::query(
            "SELECT DISTINCT e.stream_id, s.epoch, s.replication_factor \
             FROM extent e \
             INNER JOIN stream s ON e.stream_id = s.stream_id \
             WHERE e.state = ?",
        )
        .bind(ExtentState::Active.as_u8())
        .fetch_all(&self.pool)
        .await
        .context(DatabaseSnafu {
            message: "get_streams_with_active_extents_and_rf",
        })?;

        Ok(rows
            .into_iter()
            .map(|r| {
                (
                    StreamId(r.get::<u32, _>("stream_id")),
                    Epoch(r.get::<i32, _>("epoch") as u32),
                    r.get::<u8, _>("replication_factor"),
                )
            })
            .collect())
    }

    /// Get all streams that currently have NO `Active` extent (e.g., after a
    /// graceful `SIGTERM` `SealedOnly` flush on `N = 2, RF = 2` or backpressure
    /// seal), along with whether any unflushed `Sealed` S3 extent still exists
    /// on the stream (`has_sealed_s3`).
    pub async fn get_streams_without_active_extent(
        &self,
    ) -> Result<Vec<(StreamId, Epoch, u8, bool)>, StorageError> {
        let rows = sqlx::query(
            "SELECT s.stream_id, s.epoch, s.replication_factor, \
                    (s.storage_class = 0 AND EXISTS ( \
                        SELECT 1 FROM extent es \
                        WHERE es.stream_id = s.stream_id AND es.state = ? \
                    )) AS has_sealed_s3 \
             FROM stream s \
             WHERE NOT EXISTS ( \
                 SELECT 1 FROM extent e \
                 WHERE e.stream_id = s.stream_id AND e.state = ? \
             ) \
             ORDER BY s.stream_id ASC",
        )
        .bind(ExtentState::Sealed.as_u8())
        .bind(ExtentState::Active.as_u8())
        .fetch_all(&self.pool)
        .await
        .context(DatabaseSnafu {
            message: "get_streams_without_active_extent",
        })?;

        Ok(rows
            .into_iter()
            .map(|r| {
                (
                    StreamId(r.get::<u32, _>("stream_id")),
                    Epoch(r.get::<i32, _>("epoch") as u32),
                    r.get::<u8, _>("replication_factor"),
                    r.get::<i64, _>("has_sealed_s3") != 0,
                )
            })
            .collect())
    }

    /// Returns `true` if `stream_id` has any unflushed `Sealed` extent at `epoch`.
    pub async fn has_unflushed_sealed_extents_at_epoch(
        &self,
        stream_id: StreamId,
        epoch: Epoch,
    ) -> Result<bool, StorageError> {
        let row = sqlx::query(
            "SELECT EXISTS ( \
                 SELECT 1 FROM extent \
                 WHERE stream_id = ? AND epoch = ? AND state = ? \
             ) AS has_sealed",
        )
        .bind(stream_id.0)
        .bind(epoch.0 as i32)
        .bind(ExtentState::Sealed.as_u8())
        .fetch_one(&self.pool)
        .await
        .context(DatabaseSnafu {
            message: "has_unflushed_sealed_extents_at_epoch",
        })?;
        Ok(row.get::<i64, _>("has_sealed") != 0)
    }

    /// Return the maximum recorded `max_timestamp` across `Sealed`/`Flushed`
    /// extents of `stream_id` at or before `epoch` so reopening an empty
    /// `Flushed` tail extent preserves cross-epoch timestamp monotonicity.
    pub async fn get_max_timestamp_at_or_before_epoch(
        &self,
        stream_id: StreamId,
        epoch: Epoch,
    ) -> Result<u64, StorageError> {
        let row = sqlx::query(
            "SELECT MAX(max_timestamp) AS max_ts \
             FROM extent \
             WHERE stream_id = ? AND epoch <= ? AND state IN (?, ?)",
        )
        .bind(stream_id.0)
        .bind(epoch.0 as i32)
        .bind(ExtentState::Sealed.as_u8())
        .bind(ExtentState::Flushed.as_u8())
        .fetch_one(&self.pool)
        .await
        .context(DatabaseSnafu {
            message: "get_max_timestamp_at_or_before_epoch",
        })?;
        Ok(row
            .try_get::<Option<u64>, _>("max_ts")
            .ok()
            .flatten()
            .unwrap_or(0))
    }

    /// Get the replication factor for a stream.
    pub async fn get_stream_replication_factor(
        &self,
        stream_id: StreamId,
    ) -> Result<u8, StorageError> {
        let row = sqlx::query("SELECT replication_factor FROM stream WHERE stream_id = ?")
            .bind(stream_id.0)
            .fetch_one(&self.pool)
            .await
            .context(DatabaseSnafu {
                message: "get_stream_replication_factor",
            })?;

        Ok(row.get::<u8, _>("replication_factor"))
    }

    /// Get the cache_extents (max extents to retain in memory) for a stream.
    pub async fn get_stream_cache_extents(&self, stream_id: StreamId) -> Result<u16, StorageError> {
        let row = sqlx::query("SELECT cache_extents FROM stream WHERE stream_id = ?")
            .bind(stream_id.0)
            .fetch_one(&self.pool)
            .await
            .context(DatabaseSnafu {
                message: "get_stream_cache_extents",
            })?;

        Ok(row.get::<u16, _>("cache_extents"))
    }

    /// Get the min and max extent capacity bounds for a stream.
    pub async fn get_stream_capacity_bounds(
        &self,
        stream_id: StreamId,
    ) -> Result<(u32, u32), StorageError> {
        let row = sqlx::query(
            "SELECT min_extent_capacity, max_extent_capacity FROM stream WHERE stream_id = ?",
        )
        .bind(stream_id.0)
        .fetch_one(&self.pool)
        .await
        .context(DatabaseSnafu {
            message: "get_stream_capacity_bounds",
        })?;

        let min = row.get::<i32, _>("min_extent_capacity") as u32;
        let max = row.get::<i32, _>("max_extent_capacity") as u32;
        Ok((min, max))
    }

    /// Get the extent growth factor for a stream.
    pub async fn get_stream_growth_factor(&self, stream_id: StreamId) -> Result<u8, StorageError> {
        let row = sqlx::query("SELECT extent_growth_factor FROM stream WHERE stream_id = ?")
            .bind(stream_id.0)
            .fetch_one(&self.pool)
            .await
            .context(DatabaseSnafu {
                message: "get_stream_growth_factor",
            })?;

        Ok(row.get::<u8, _>("extent_growth_factor"))
    }

    // ── Extent operations ──

    /// Atomically fence the expected stream epoch, bump it by 1, reconcile any
    /// autonomous predecessor/sealed extents, seal the target extent (plus any
    /// other active extent at `expected_epoch`), allocate a successor extent at
    /// `new_epoch`, and insert its replica set in a single MySQL transaction.
    ///
    /// Performing reconciliation inside this transaction guarantees that a DB
    /// failure rolls back the epoch bump rather than leaving permanent metadata
    /// gaps (ISSUE3-002).
    ///
    /// If another caller already advanced `stream.epoch` past `expected_epoch`,
    /// no rows are modified and `EpochSealResult::EpochAlreadyAdvanced` is returned.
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
        producer_state: &common::producer_state::ProducerStateUpdate,
    ) -> Result<EpochSealResult, StorageError> {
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
        )
        .await
    }

    /// Atomically replace a never-activated (`primary_ready = 0`) epoch with a
    /// fresh successor epoch at `start_offset`.
    ///
    /// Checks `primary_ready = 0` under `FOR UPDATE` after locking the `stream`
    /// row (same lock order as `mark_extent_primary_ready_if_current`). If another
    /// SM already flipped `primary_ready = 1` concurrently, returns
    /// `EpochSealResult::ExtentAlreadyReady` without modifying any rows so no
    /// acknowledged writes on `expected_epoch` can ever be truncated.
    pub async fn bump_epoch_if_unready(
        &self,
        stream_id: StreamId,
        expected_epoch: Epoch,
        extent_id: ExtentId,
        start_offset: u64,
        nodes: &[(String, u8)],
    ) -> Result<EpochSealResult, StorageError> {
        self.bump_epoch_and_seal_allocate_inner(
            stream_id,
            expected_epoch,
            extent_id,
            start_offset,
            0,
            0,
            nodes,
            &[],
            &common::producer_state::ProducerStateUpdate::Preserve,
            true,
        )
        .await
    }

    /// Upsert one reconciled autonomous predecessor/sealed extent inside an open
    /// MySQL transaction without ever regressing `Flushed -> Sealed`.
    #[allow(clippy::too_many_arguments)]
    async fn upsert_reconciled_extent_tx(
        tx: &mut sqlx::Transaction<'_, sqlx::MySql>,
        stream_id: StreamId,
        expected_epoch: Epoch,
        extent_id: ExtentId,
        start_offset: u64,
        end_offset: u64,
        first_timestamp_ms: u64,
        max_timestamp_ms: u64,
        context_msg: &'static str,
    ) -> Result<(), StorageError> {
        let (eff_min_ts, eff_max_ts) = if end_offset > start_offset {
            (first_timestamp_ms, max_timestamp_ms)
        } else {
            (0, 0)
        };
        sqlx::query(
            "INSERT INTO extent (stream_id, extent_id, start_offset, end_offset, first_timestamp, max_timestamp, state, epoch, primary_ready, sealed_at) \
             VALUES (?, ?, ?, ?, ?, ?, ?, ?, 1, NOW(3)) \
             ON DUPLICATE KEY UPDATE \
               start_offset = IF(VALUES(start_offset) > 0, VALUES(start_offset), start_offset), \
               end_offset = IF(state = ?, end_offset, GREATEST(start_offset, VALUES(end_offset))), \
               first_timestamp = IF(state = ? OR VALUES(end_offset) <= VALUES(start_offset), first_timestamp, VALUES(first_timestamp)), \
               max_timestamp = IF(state = ? OR VALUES(end_offset) <= VALUES(start_offset), max_timestamp, VALUES(max_timestamp)), \
               sealed_at = IF(state = ?, IFNULL(sealed_at, NOW(3)), sealed_at), \
               state = IF(state = ?, VALUES(state), state)",
        )
        .bind(stream_id.0)
        .bind(extent_id.0 as i64)
        .bind(start_offset as i64)
        .bind(end_offset as i64)
        .bind(eff_min_ts)
        .bind(eff_max_ts)
        .bind(ExtentState::Sealed.as_u8())
        .bind(expected_epoch.0 as i32)
        .bind(ExtentState::Flushed.as_u8())
        .bind(ExtentState::Flushed.as_u8())
        .bind(ExtentState::Flushed.as_u8())
        .bind(ExtentState::Active.as_u8())
        .bind(ExtentState::Active.as_u8())
        .execute(&mut **tx)
        .await
        .context(DatabaseSnafu {
            message: context_msg,
        })?;
        Ok(())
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
        producer_state: &common::producer_state::ProducerStateUpdate,
        require_unready: bool,
    ) -> Result<EpochSealResult, StorageError> {
        if nodes.is_empty() {
            return InternalSnafu {
                message: "bump_epoch_and_seal_allocate: empty node list",
            }
            .fail();
        }

        let mut conn = self.pool.acquire().await.context(DatabaseSnafu {
            message: "acquire connection",
        })?;
        let mut tx = conn.begin().await.context(DatabaseSnafu {
            message: "begin transaction",
        })?;

        // Step 1: Lock the stream row and fence on the observed epoch.
        let stream_row =
            sqlx::query("SELECT epoch, trim_offset FROM stream WHERE stream_id = ? FOR UPDATE")
                .bind(stream_id.0)
                .fetch_optional(&mut *tx)
                .await
                .context(DatabaseSnafu {
                    message: "lock stream for epoch seal",
                })?;

        let stream_row = stream_row.ok_or_else(|| {
            InternalSnafu {
                message: format!("stream {} not found", stream_id),
            }
            .build()
        })?;

        let current_epoch = Epoch(stream_row.get::<i32, _>("epoch") as u32);
        let trim_offset = stream_row.get::<u64, _>("trim_offset");
        if current_epoch != expected_epoch {
            // Another caller already bumped the epoch — return the current epoch's primary.
            let replica = sqlx::query(
                "SELECT node_addr FROM stream_replica \
                 WHERE stream_id = ? AND epoch = ? AND role = 0",
            )
            .bind(stream_id.0)
            .bind(current_epoch.0 as i32)
            .fetch_optional(&mut *tx)
            .await
            .context(DatabaseSnafu {
                message: "find current epoch primary",
            })?;

            let primary_addr = replica
                .map(|r| r.get::<String, _>("node_addr"))
                .unwrap_or_default();

            tx.commit()
                .await
                .context(DatabaseSnafu { message: "commit" })?;

            return Ok(EpochSealResult::EpochAlreadyAdvanced {
                current_epoch,
                primary_addr,
            });
        }

        if require_unready {
            let ready: Option<u8> = sqlx::query(
                "SELECT primary_ready FROM extent WHERE stream_id = ? AND extent_id = ? FOR UPDATE",
            )
            .bind(stream_id.0)
            .bind(extent_id.0 as i64)
            .fetch_optional(&mut *tx)
            .await
            .context(DatabaseSnafu {
                message: "check extent primary_ready inside unready epoch seal tx",
            })?
            .and_then(|r| r.try_get::<u8, _>("primary_ready").ok());

            if ready != Some(0) {
                tx.commit()
                    .await
                    .context(DatabaseSnafu { message: "commit" })?;
                return Ok(EpochSealResult::ExtentAlreadyReady);
            }
        }

        let new_epoch = Epoch(expected_epoch.0 + 1);

        // Step 2: Advance stream epoch within the same transaction.
        let bump_res = sqlx::query("UPDATE stream SET epoch = ? WHERE stream_id = ? AND epoch = ?")
            .bind(new_epoch.0 as i32)
            .bind(stream_id.0)
            .bind(expected_epoch.0 as i32)
            .execute(&mut *tx)
            .await
            .context(DatabaseSnafu {
                message: "bump stream epoch",
            })?;

        if bump_res.rows_affected() == 0 {
            return InternalSnafu {
                message: "epoch CAS failed inside transaction",
            }
            .fail();
        }

        let (effective_sealed_eid, effective_end_offset, max_reconciled_eid) =
            Self::seal_epoch_extents_tx(
                &mut tx,
                stream_id,
                expected_epoch,
                trim_offset,
                extent_id,
                end_offset,
                first_timestamp_ms,
                max_timestamp_ms,
                reconciled_extents,
            )
            .await?;

        // IDP-002: Persist the truncated producer_state snapshot atomically with the epoch seal
        // (binding SQL NULL when a live seal truncated all batches away, and failing closed on
        // corrupt CRC). Only `Preserve` (metadata-only reopen / unready bump) skips the UPDATE.
        if let common::producer_state::ProducerStateUpdate::Replace(opt_blob) = producer_state {
            let truncated = match opt_blob.as_deref() {
                Some(blob) if !blob.is_empty() => {
                    common::producer_state::truncate_producer_state_blob(blob, effective_end_offset)
                        .map_err(|e| {
                            InternalSnafu {
                                message: format!(
                                    "corrupt producer_state during epoch bump for stream {stream_id}: {e}"
                                ),
                            }
                            .build()
                        })?
                }
                _ => None,
            };
            sqlx::query("UPDATE stream SET producer_state = ? WHERE stream_id = ?")
                .bind(truncated.as_deref())
                .bind(stream_id.0)
                .execute(&mut *tx)
                .await
                .context(DatabaseSnafu {
                    message: "update stream producer_state on epoch bump",
                })?;
        }

        // Step 4: Lock and increment stream_sequence atomically.
        sqlx::query("SELECT next_extent_id FROM stream_sequence WHERE stream_id = ? FOR UPDATE")
            .bind(stream_id.0)
            .fetch_one(&mut *tx)
            .await
            .context(DatabaseSnafu {
                message: "lock stream_sequence",
            })?;

        sqlx::query(
            "UPDATE stream_sequence SET next_extent_id = GREATEST(next_extent_id, ?) + 1 WHERE stream_id = ?",
        )
        .bind(max_reconciled_eid as i64)
        .bind(stream_id.0)
        .execute(&mut *tx)
        .await
        .context(DatabaseSnafu {
            message: "increment stream_sequence",
        })?;

        let seq_row = sqlx::query("SELECT next_extent_id FROM stream_sequence WHERE stream_id = ?")
            .bind(stream_id.0)
            .fetch_one(&mut *tx)
            .await
            .context(DatabaseSnafu {
                message: "read stream_sequence",
            })?;

        let new_extent_id = ExtentId(seq_row.get::<i64, _>("next_extent_id") as u32);
        let new_start_offset = effective_end_offset;

        // Step 5: Insert the new Active extent at new_epoch with primary_ready = 0.
        // Client discovery (DescribeStream/DescribeExtent/Seek) hides unready
        // extents until Primary RegisterExtent succeeds and flips primary_ready = 1.
        sqlx::query(
            "INSERT INTO extent (stream_id, extent_id, start_offset, end_offset, state, epoch, primary_ready) VALUES (?, ?, ?, ?, ?, ?, 0)",
        )
        .bind(stream_id.0)
        .bind(new_extent_id.0 as i64)
        .bind(new_start_offset as i64)
        .bind(new_start_offset as i64)
        .bind(ExtentState::Active.as_u8())
        .bind(new_epoch.0 as i32)
        .execute(&mut *tx)
        .await
        .context(DatabaseSnafu {
            message: "insert successor extent",
        })?;

        // Step 6: Insert stream_replica rows for (stream_id, new_epoch), snapshotting
        // each node's current process incarnation_id for in-place restart detection.
        // Match both `Alive` and `Draining` so pre-picked candidates that concurrently
        // started draining during Phase 1 (R2-5) still snapshot their live incarnation.
        for (addr, role) in nodes {
            sqlx::query(
                "INSERT IGNORE INTO stream_replica (stream_id, epoch, node_addr, role, node_incarnation) \
                 VALUES (?, ?, ?, ?, COALESCE((SELECT incarnation_id FROM node WHERE addr = ? AND state IN (?, ?) LIMIT 1), 0))",
            )
            .bind(stream_id.0)
            .bind(new_epoch.0 as i32)
            .bind(addr)
            .bind(*role)
            .bind(addr)
            .bind(NodeState::Alive.as_u8())
            .bind(NodeState::Draining.as_u8())
            .execute(&mut *tx)
            .await
            .context(DatabaseSnafu {
                message: "insert successor stream_replica",
            })?;
        }

        tx.commit()
            .await
            .context(DatabaseSnafu { message: "commit" })?;

        Ok(EpochSealResult::Sealed {
            new_epoch,
            new_extent_id,
            effective_sealed_extent_id: effective_sealed_eid,
            effective_end_offset,
        })
    }

    /// Mark an extent as ready on its Primary after `RegisterExtent` succeeds.
    pub async fn mark_extent_primary_ready(
        &self,
        stream_id: StreamId,
        extent_id: ExtentId,
    ) -> Result<(), StorageError> {
        sqlx::query("UPDATE extent SET primary_ready = 1 WHERE stream_id = ? AND extent_id = ?")
            .bind(stream_id.0)
            .bind(extent_id.0 as i64)
            .execute(&self.pool)
            .await
            .context(DatabaseSnafu {
                message: "mark_extent_primary_ready",
            })?;
        Ok(())
    }

    /// Atomically mark `extent_id` ready (`primary_ready = 1`) only if the stream
    /// is still at `expected_epoch`.
    ///
    /// Locks `stream FOR UPDATE` before updating `extent`, matching the lock order
    /// of `bump_epoch_and_seal_allocate_inner` and linearizing readiness publication
    /// against `bump_epoch_if_unready`.
    ///
    /// Returns `Ok(true)` if the stream was still at `expected_epoch` (and
    /// `primary_ready` is now `1`), or `Ok(false)` if the stream already advanced.
    pub async fn mark_extent_primary_ready_if_current(
        &self,
        stream_id: StreamId,
        extent_id: ExtentId,
        expected_epoch: Epoch,
    ) -> Result<bool, StorageError> {
        let mut conn = self.pool.acquire().await.context(DatabaseSnafu {
            message: "acquire connection for mark_extent_primary_ready_if_current",
        })?;
        let mut tx = conn.begin().await.context(DatabaseSnafu {
            message: "begin tx for mark_extent_primary_ready_if_current",
        })?;

        let row = sqlx::query("SELECT epoch FROM stream WHERE stream_id = ? FOR UPDATE")
            .bind(stream_id.0)
            .fetch_optional(&mut *tx)
            .await
            .context(DatabaseSnafu {
                message: "lock stream for mark_extent_primary_ready_if_current",
            })?;

        let Some(row) = row else {
            tx.commit().await.context(DatabaseSnafu {
                message: "commit mark_extent_primary_ready_if_current",
            })?;
            return Ok(false);
        };

        let current_epoch = Epoch(row.get::<i32, _>("epoch") as u32);
        if current_epoch != expected_epoch {
            tx.commit().await.context(DatabaseSnafu {
                message: "commit mark_extent_primary_ready_if_current",
            })?;
            return Ok(false);
        }

        sqlx::query("UPDATE extent SET primary_ready = 1 WHERE stream_id = ? AND extent_id = ?")
            .bind(stream_id.0)
            .bind(extent_id.0 as i64)
            .execute(&mut *tx)
            .await
            .context(DatabaseSnafu {
                message: "mark_extent_primary_ready_if_current update",
            })?;

        tx.commit().await.context(DatabaseSnafu {
            message: "commit mark_extent_primary_ready_if_current",
        })?;
        Ok(true)
    }

    /// Return all extents whose Phase 2 `SealExtentNodeCommit` has not yet been
    /// acknowledged by all live replicas of their epoch (ISSUE5-001).
    pub async fn get_commit_pending_extents(&self) -> Result<Vec<StaleExtentRow>, StorageError> {
        let rows = sqlx::query(
            "SELECT stream_id, extent_id, epoch, start_offset, end_offset \
             FROM extent WHERE commit_pending = 1 \
             ORDER BY stream_id, extent_id",
        )
        .fetch_all(&self.pool)
        .await
        .context(DatabaseSnafu {
            message: "get_commit_pending_extents",
        })?;

        Ok(rows
            .into_iter()
            .map(|r| StaleExtentRow {
                stream_id: StreamId(r.get::<u32, _>("stream_id")),
                extent_id: ExtentId(r.get::<i64, _>("extent_id") as u32),
                epoch: Epoch(r.get::<i32, _>("epoch") as u32),
                start_offset: r.get::<i64, _>("start_offset") as u64,
                end_offset: r.get::<i64, _>("end_offset") as u64,
            })
            .collect())
    }

    /// Clear `commit_pending` once all live replicas of an extent's epoch have
    /// acknowledged Phase 2 `SealExtentNodeCommit` (ISSUE5-001).
    pub async fn clear_extent_commit_pending(
        &self,
        stream_id: StreamId,
        extent_id: ExtentId,
    ) -> Result<(), StorageError> {
        sqlx::query("UPDATE extent SET commit_pending = 0 WHERE stream_id = ? AND extent_id = ?")
            .bind(stream_id.0)
            .bind(extent_id.0 as i64)
            .execute(&self.pool)
            .await
            .context(DatabaseSnafu {
                message: "clear_extent_commit_pending",
            })?;
        Ok(())
    }

    /// Return all active extents whose Primary has not yet acknowledged `RegisterExtent`.
    pub async fn get_unready_active_extents(&self) -> Result<Vec<ExtentRow>, StorageError> {
        let rows = sqlx::query(
            "SELECT extent_id, stream_id, start_offset, end_offset, first_timestamp, max_timestamp, state, epoch, s3_key, primary_ready \
             FROM extent WHERE state = ? AND primary_ready = 0 \
             ORDER BY stream_id, extent_id",
        )
        .bind(ExtentState::Active.as_u8())
        .fetch_all(&self.pool)
        .await
        .context(DatabaseSnafu {
            message: "get_unready_active_extents",
        })?;

        Ok(rows.into_iter().map(Self::map_extent_row).collect())
    }

    /// Return all `Sealed` (not yet `Flushed`) extents belonging to `(stream_id, epoch)`,
    /// ordered by `extent_id` ascending. Used for immediate DR flush when a Primary
    /// dies or restarts in-place and loses all in-memory extents of the sealed epoch.
    pub async fn get_sealed_extents_for_epoch(
        &self,
        stream_id: StreamId,
        epoch: Epoch,
    ) -> Result<Vec<ExtentRow>, StorageError> {
        let rows = sqlx::query(
            "SELECT extent_id, stream_id, start_offset, end_offset, first_timestamp, max_timestamp, state, epoch, s3_key, primary_ready \
             FROM extent WHERE stream_id = ? AND epoch = ? AND state = ? \
             ORDER BY extent_id ASC",
        )
        .bind(stream_id.0)
        .bind(epoch.0 as i32)
        .bind(ExtentState::Sealed.as_u8())
        .fetch_all(&self.pool)
        .await
        .context(DatabaseSnafu {
            message: "get_sealed_extents_for_epoch",
        })?;

        Ok(rows.into_iter().map(Self::map_extent_row).collect())
    }

    /// Return the latest sealed extent belonging to `(stream_id, epoch)`, if any.
    pub async fn get_latest_sealed_extent_for_epoch(
        &self,
        stream_id: StreamId,
        epoch: Epoch,
    ) -> Result<Option<ExtentRow>, StorageError> {
        let row = sqlx::query(
            "SELECT extent_id, stream_id, start_offset, end_offset, first_timestamp, max_timestamp, state, epoch, s3_key, primary_ready \
             FROM extent WHERE stream_id = ? AND epoch = ? AND state IN (?, ?) \
             ORDER BY extent_id DESC LIMIT 1",
        )
        .bind(stream_id.0)
        .bind(epoch.0 as i32)
        .bind(ExtentState::Sealed.as_u8())
        .bind(ExtentState::Flushed.as_u8())
        .fetch_optional(&self.pool)
        .await
        .context(DatabaseSnafu {
            message: "get_latest_sealed_extent_for_epoch",
        })?;

        Ok(row.map(Self::map_extent_row))
    }

    /// Get the active extent for a stream (there should be at most one).
    pub async fn get_active_extent(
        &self,
        stream_id: StreamId,
    ) -> Result<Option<ExtentRow>, StorageError> {
        let row = sqlx::query(
            "SELECT extent_id, stream_id, start_offset, end_offset, first_timestamp, max_timestamp, state, epoch, s3_key, primary_ready \
             FROM extent WHERE stream_id = ? AND state = ? ORDER BY extent_id DESC LIMIT 1",
        )
        .bind(stream_id.0)
        .bind(ExtentState::Active.as_u8())
        .fetch_optional(&self.pool)
        .await
        .context(DatabaseSnafu {
            message: "get_active_extent",
        })?;

        Ok(row.map(Self::map_extent_row))
    }

    /// Get the latest extent belonging to `(stream_id, epoch)` regardless of state.
    ///
    /// Used as a fallback during epoch seal when an autonomous `SealedOnly`
    /// backpressure seal transitioned the epoch's last extent to `Sealed`
    /// without allocating a within-epoch successor.
    pub async fn get_latest_extent_at_epoch(
        &self,
        stream_id: StreamId,
        epoch: Epoch,
    ) -> Result<Option<ExtentRow>, StorageError> {
        let row = sqlx::query(
            "SELECT extent_id, stream_id, start_offset, end_offset, first_timestamp, max_timestamp, state, epoch, s3_key, primary_ready \
             FROM extent WHERE stream_id = ? AND epoch = ? ORDER BY extent_id DESC LIMIT 1",
        )
        .bind(stream_id.0)
        .bind(epoch.0 as i32)
        .fetch_optional(&self.pool)
        .await
        .context(DatabaseSnafu {
            message: "get_latest_extent_at_epoch",
        })?;

        Ok(row.map(Self::map_extent_row))
    }

    /// Get all extents for a stream, ordered by extent_id.
    pub async fn get_extents(&self, stream_id: StreamId) -> Result<Vec<ExtentRow>, StorageError> {
        let rows = sqlx::query(
            "SELECT extent_id, stream_id, start_offset, end_offset, first_timestamp, max_timestamp, state, epoch, s3_key, primary_ready \
             FROM extent WHERE stream_id = ? ORDER BY extent_id",
        )
        .bind(stream_id.0)
        .fetch_all(&self.pool)
        .await
        .context(DatabaseSnafu {
            message: "get_extents",
        })?;

        Ok(rows.into_iter().map(Self::map_extent_row).collect())
    }

    /// Get all active extents that have a replica on the given node address.
    pub async fn get_active_extents_on_node(
        &self,
        node_addr: &str,
    ) -> Result<Vec<ExtentRow>, StorageError> {
        let rows = sqlx::query(
            "SELECT e.extent_id, e.stream_id, e.start_offset, e.end_offset, e.first_timestamp, e.max_timestamp, e.state, e.epoch, e.s3_key, e.primary_ready \
             FROM extent e \
             INNER JOIN stream_replica r ON e.stream_id = r.stream_id AND e.epoch = r.epoch \
             WHERE r.node_addr = ? AND e.state = ?",
        )
        .bind(node_addr)
        .bind(ExtentState::Active.as_u8())
        .fetch_all(&self.pool)
        .await
        .context(DatabaseSnafu {
            message: "get_active_extents_on_node",
        })?;

        Ok(rows.into_iter().map(Self::map_extent_row).collect())
    }

    /// Get all replicas for a (stream, epoch) pair, ordered by role.
    pub async fn get_replicas(
        &self,
        stream_id: StreamId,
        epoch: Epoch,
    ) -> Result<Vec<StreamReplicaRow>, StorageError> {
        let rows = sqlx::query(
            "SELECT stream_id, epoch, node_addr, role \
             FROM stream_replica \
             WHERE stream_id = ? AND epoch = ? ORDER BY role",
        )
        .bind(stream_id.0)
        .bind(epoch.0 as i32)
        .fetch_all(&self.pool)
        .await
        .context(DatabaseSnafu {
            message: "get_replicas",
        })?;

        Ok(rows
            .into_iter()
            .map(|r| StreamReplicaRow {
                stream_id: StreamId(r.get::<u32, _>("stream_id")),
                epoch: Epoch(r.get::<i32, _>("epoch") as u32),
                node_addr: r.get("node_addr"),
                role: r.get::<i8, _>("role") as u8,
            })
            .collect())
    }

    /// Map a sqlx Row to an ExtentRow.
    fn map_extent_row(r: sqlx::mysql::MySqlRow) -> ExtentRow {
        let state_val = r.get::<i8, _>("state") as u8;
        let s3_key = r
            .try_get::<Option<String>, _>("s3_key")
            .ok()
            .flatten()
            .filter(|k| !k.is_empty());
        let primary_ready = r
            .try_get::<u8, _>("primary_ready")
            .map(|v| v != 0)
            .unwrap_or(true);
        let first_timestamp_ms = r.try_get::<u64, _>("first_timestamp").unwrap_or(0);
        let max_timestamp_ms = r.try_get::<u64, _>("max_timestamp").unwrap_or(0);
        ExtentRow {
            extent_id: ExtentId(r.get::<i64, _>("extent_id") as u32),
            stream_id: StreamId(r.get::<u32, _>("stream_id")),
            start_offset: r.get::<i64, _>("start_offset") as u64,
            end_offset: r.get::<i64, _>("end_offset") as u64,
            first_timestamp_ms,
            max_timestamp_ms,
            state: ExtentState::from_u8(state_val).unwrap_or(ExtentState::Unspecified),
            epoch: Epoch(r.get::<i32, _>("epoch") as u32),
            s3_key,
            primary_ready,
        }
    }

    // ── Management API queries ──

    /// Get replicas for a (stream, epoch) with node liveness info and raw `NodeState`,
    /// ordered by role (Primary first).
    ///
    /// A replica is considered alive (reachable with live RAM state) when the serving
    /// node is `Alive` or `Draining` AND its current process `incarnation_id` matches
    /// the incarnation recorded when this epoch was assigned (`node_incarnation == 0`
    /// disables the check for legacy/test fixtures). An in-place ExtentNode restart on
    /// the same IP immediately marks prior-incarnation replicas stale so proactive
    /// failover triggers without waiting for heartbeat expiry (ISSUE3-001).
    pub(crate) async fn get_replicas_with_node_state(
        &self,
        stream_id: StreamId,
        epoch: Epoch,
    ) -> Result<Vec<(ReplicaDetail, NodeState)>, StorageError> {
        let rows = sqlx::query(
            "SELECT r.node_addr, r.role, COALESCE(n.state, 0) AS node_state, \
                    r.node_incarnation, n.incarnation_id AS current_incarnation \
             FROM stream_replica r \
             LEFT JOIN node n ON r.node_addr = n.addr AND n.state IN (?, ?) \
             WHERE r.stream_id = ? AND r.epoch = ? \
             ORDER BY r.role",
        )
        .bind(NodeState::Alive.as_u8())
        .bind(NodeState::Draining.as_u8())
        .bind(stream_id.0)
        .bind(epoch.0 as i32)
        .fetch_all(&self.pool)
        .await
        .context(DatabaseSnafu {
            message: "get_replicas_with_liveness",
        })?;

        Ok(rows
            .into_iter()
            .map(|r| {
                let state_val = r.get::<i8, _>("node_state") as u8;
                let node_state = NodeState::from_u8(state_val).unwrap_or(NodeState::Unspecified);
                let replica_inc = r.get::<u64, _>("node_incarnation");
                let current_inc = r.get::<Option<u64>, _>("current_incarnation").unwrap_or(0);
                let incarnation_matches = replica_inc == 0 || replica_inc == current_inc;
                let reachable = matches!(node_state, NodeState::Alive | NodeState::Draining);
                (
                    ReplicaDetail {
                        node_addr: r.get("node_addr"),
                        role: r.get::<i8, _>("role") as u8,
                        is_alive: reachable && incarnation_matches,
                    },
                    node_state,
                )
            })
            .collect())
    }

    /// Get replicas for a (stream, epoch) with node liveness info, ordered by role (Primary first).
    pub async fn get_replicas_with_liveness(
        &self,
        stream_id: StreamId,
        epoch: Epoch,
    ) -> Result<Vec<ReplicaDetail>, StorageError> {
        Ok(self
            .get_replicas_with_node_state(stream_id, epoch)
            .await?
            .into_iter()
            .map(|(detail, _)| detail)
            .collect())
    }

    /// Describe extents for a stream with full replica info and node liveness.
    ///
    /// Returns extents ordered by extent_id **descending** (latest first).
    /// - `count = 0`: return all extents.
    /// - `count = 1`: return just the latest (typically the active/mutable) extent.
    /// - `count = N`: return at most N extents from latest to earliest.
    pub async fn describe_stream_extents(
        &self,
        stream_id: StreamId,
        count: u32,
    ) -> Result<Vec<ExtentInfo>, StorageError> {
        let extent_rows = if count == 0 {
            sqlx::query(
                "SELECT extent_id, stream_id, start_offset, end_offset, first_timestamp, max_timestamp, state, epoch, s3_key, primary_ready \
                 FROM extent WHERE stream_id = ? AND primary_ready = 1 ORDER BY extent_id DESC",
            )
            .bind(stream_id.0)
            .fetch_all(&self.pool)
            .await
        } else {
            sqlx::query(
                "SELECT extent_id, stream_id, start_offset, end_offset, first_timestamp, max_timestamp, state, epoch, s3_key, primary_ready \
                 FROM extent WHERE stream_id = ? AND primary_ready = 1 ORDER BY extent_id DESC LIMIT ?",
            )
            .bind(stream_id.0)
            .bind(count)
            .fetch_all(&self.pool)
            .await
        }
        .context(DatabaseSnafu {
            message: "describe_stream_extents",
        })?;

        if extent_rows.is_empty() {
            return Ok(Vec::new());
        }

        // Collect only the distinct epochs present in `extent_rows` so
        // `DescribeStream(count = 1)` does not scan every historical epoch in
        // `stream_replica` (`CARBON-015`).
        let mut unique_epochs: Vec<i32> = Vec::with_capacity(extent_rows.len());
        for row in &extent_rows {
            let ep = row.get::<i32, _>("epoch");
            if !unique_epochs.contains(&ep) {
                unique_epochs.push(ep);
            }
        }

        let replica_rows = if unique_epochs.len() == 1 {
            sqlx::query(
                "SELECT r.epoch, r.node_addr, r.role, COALESCE(n.state, 0) AS node_state, \
                        r.node_incarnation, n.incarnation_id AS current_incarnation \
                 FROM stream_replica r \
                 LEFT JOIN node n ON r.node_addr = n.addr AND n.state IN (?, ?) \
                 WHERE r.stream_id = ? AND r.epoch = ? \
                 ORDER BY r.epoch, r.role",
            )
            .bind(NodeState::Alive.as_u8())
            .bind(NodeState::Draining.as_u8())
            .bind(stream_id.0)
            .bind(unique_epochs[0])
            .fetch_all(&self.pool)
            .await
        } else {
            let mut qb: sqlx::QueryBuilder<sqlx::MySql> = sqlx::QueryBuilder::new(
                "SELECT r.epoch, r.node_addr, r.role, COALESCE(n.state, 0) AS node_state, \
                        r.node_incarnation, n.incarnation_id AS current_incarnation \
                 FROM stream_replica r \
                 LEFT JOIN node n ON r.node_addr = n.addr AND n.state IN (",
            );
            qb.push_bind(NodeState::Alive.as_u8());
            qb.push(", ");
            qb.push_bind(NodeState::Draining.as_u8());
            qb.push(") WHERE r.stream_id = ");
            qb.push_bind(stream_id.0);
            qb.push(" AND r.epoch IN (");
            let mut separated = qb.separated(", ");
            for ep in &unique_epochs {
                separated.push_bind(*ep);
            }
            separated.push_unseparated(") ORDER BY r.epoch, r.role");
            qb.build().fetch_all(&self.pool).await
        }
        .context(DatabaseSnafu {
            message: "describe_stream_extents (replicas)",
        })?;

        let mut replicas_by_epoch: HashMap<Epoch, Vec<ReplicaDetail>> = HashMap::new();
        for r in replica_rows {
            let epoch = Epoch(r.get::<i32, _>("epoch") as u32);
            let state_val = r.get::<i8, _>("node_state") as u8;
            let node_state = NodeState::from_u8(state_val).unwrap_or(NodeState::Unspecified);
            let replica_inc = r.get::<u64, _>("node_incarnation");
            let current_inc = r.get::<Option<u64>, _>("current_incarnation").unwrap_or(0);
            let incarnation_matches = replica_inc == 0 || replica_inc == current_inc;
            let reachable = matches!(node_state, NodeState::Alive | NodeState::Draining);
            replicas_by_epoch
                .entry(epoch)
                .or_default()
                .push(ReplicaDetail {
                    node_addr: r.get("node_addr"),
                    role: r.get::<i8, _>("role") as u8,
                    is_alive: reachable && incarnation_matches,
                });
        }

        let mut result = Vec::with_capacity(extent_rows.len());
        for row in extent_rows {
            let ext = Self::map_extent_row(row);
            let replicas = replicas_by_epoch
                .get(&ext.epoch)
                .cloned()
                .unwrap_or_default();
            result.push(ExtentInfo {
                extent_id: ext.extent_id.0,
                start_offset: ext.start_offset,
                end_offset: ext.end_offset,
                epoch: ext.epoch,
                state: ext.state,
                replicas,
                s3_key: ext.s3_key,
                first_timestamp_ms: ext.first_timestamp_ms,
                max_timestamp_ms: ext.max_timestamp_ms,
            });
        }
        Ok(result)
    }

    /// Describe a single extent with full replica info and node liveness.
    ///
    /// Returns `None` if the extent does not exist.
    pub async fn describe_extent(
        &self,
        stream_id: StreamId,
        extent_id: ExtentId,
    ) -> Result<Option<ExtentInfo>, StorageError> {
        let row = sqlx::query(
            "SELECT extent_id, stream_id, start_offset, end_offset, first_timestamp, max_timestamp, state, epoch, s3_key, primary_ready \
             FROM extent WHERE stream_id = ? AND extent_id = ? AND primary_ready = 1",
        )
        .bind(stream_id.0)
        .bind(extent_id.0 as i64)
        .fetch_optional(&self.pool)
        .await
        .context(DatabaseSnafu {
            message: "describe_extent",
        })?;

        match row {
            None => Ok(None),
            Some(r) => {
                let ext = Self::map_extent_row(r);
                let replicas = self
                    .get_replicas_with_liveness(stream_id, ext.epoch)
                    .await?;
                Ok(Some(ExtentInfo {
                    extent_id: ext.extent_id.0,
                    start_offset: ext.start_offset,
                    end_offset: ext.end_offset,
                    epoch: ext.epoch,
                    state: ext.state,
                    replicas,
                    s3_key: ext.s3_key,
                    first_timestamp_ms: ext.first_timestamp_ms,
                    max_timestamp_ms: ext.max_timestamp_ms,
                }))
            }
        }
    }

    /// Order and filter replicas for `seek_extent` / `seek_timestamp`.
    ///
    /// For `Flushed` extents carrying an authoritative `s3_key` (which any `Alive`
    /// node can serve statelessly from S3):
    /// - Strictly `Alive` nodes are always placed first so cold reads never hit a
    ///   `Draining` node while healthy `Alive` peers exist.
    /// - When no historical replica is strictly `Alive`, currently `Alive` cluster
    ///   nodes are placed ahead of any historical `Draining` replicas (which are
    ///   demoted to `is_alive = false` whenever at least one `Alive` node exists).
    async fn resolve_seek_replicas(
        &self,
        replicas_with_state: Vec<(ReplicaDetail, NodeState)>,
        is_flushed_with_key: bool,
    ) -> Result<Vec<ReplicaDetail>, StorageError> {
        if !is_flushed_with_key {
            return Ok(replicas_with_state.into_iter().map(|(r, _)| r).collect());
        }

        let mut strictly_alive = Vec::new();
        let mut draining = Vec::new();
        let mut dead = Vec::new();
        for (rep, st) in replicas_with_state {
            if rep.is_alive && st == NodeState::Alive {
                strictly_alive.push(rep);
            } else if rep.is_alive && st == NodeState::Draining {
                draining.push(rep);
            } else {
                dead.push(rep);
            }
        }

        if !strictly_alive.is_empty() {
            // Healthy strictly-Alive historical replicas exist: steer cold reads
            // exclusively to them (demote Draining replicas so readers skip them).
            for r in &mut draining {
                r.is_alive = false;
            }
            strictly_alive.extend(draining);
            strictly_alive.extend(dead);
            return Ok(strictly_alive);
        }

        // No historical replica is strictly Alive (all are Dead/restarted/Draining):
        // prefer currently Alive cluster nodes for stateless S3 cold reads.
        let alive_nodes = self.get_alive_nodes().await?;
        if !alive_nodes.is_empty() {
            let mut result = Vec::with_capacity(alive_nodes.len() + draining.len() + dead.len());
            for node in alive_nodes {
                result.push(ReplicaDetail {
                    node_addr: node.addr,
                    role: 1,
                    is_alive: true,
                });
            }
            for mut r in draining {
                if !result
                    .iter()
                    .any(|existing| existing.node_addr == r.node_addr)
                {
                    r.is_alive = false;
                    result.push(r);
                }
            }
            for r in dead {
                if !result
                    .iter()
                    .any(|existing| existing.node_addr == r.node_addr)
                {
                    result.push(r);
                }
            }
            return Ok(result);
        }

        // Last-resort fallback when literally zero Alive nodes exist in the cluster.
        draining.extend(dead);
        Ok(draining)
    }

    /// Seek: find the extent containing the given logical offset.
    ///
    /// Resolution order:
    /// 1. Sealed/Flushed extent where `start_offset <= offset < end_offset`.
    /// 2. Active extent where `start_offset <= offset` (active extent's `end_offset` in
    ///    metadata equals `start_offset` until sealed, but it may contain data beyond that).
    ///
    /// For `Flushed` extents whose historical replicas are all dead/replaced, appends
    /// currently alive ExtentNodes so callers can serve stateless cold reads from S3.
    ///
    /// Returns `None` if no extent can serve the offset (e.g., stream has no extents, or
    /// offset is negative/invalid).
    pub async fn seek_extent(
        &self,
        stream_id: StreamId,
        offset: u64,
    ) -> Result<Option<ExtentInfo>, StorageError> {
        // Reject offsets below the stream's trimmed floor (`CARBON-015`).
        let trim_row = sqlx::query("SELECT trim_offset FROM stream WHERE stream_id = ?")
            .bind(stream_id.0)
            .fetch_optional(&self.pool)
            .await
            .context(DatabaseSnafu {
                message: "seek_extent (trim_offset)",
            })?;
        let Some(trim_row) = trim_row else {
            return Ok(None);
        };
        let trim_offset = trim_row.get::<u64, _>("trim_offset");
        if offset < trim_offset {
            return Ok(None);
        }

        // Try sealed/flushed extents first: start_offset <= offset < end_offset.
        let row = sqlx::query(
            "SELECT extent_id, stream_id, start_offset, end_offset, first_timestamp, max_timestamp, state, epoch, s3_key, primary_ready \
             FROM extent \
             WHERE stream_id = ? AND state IN (?, ?) AND primary_ready = 1 \
               AND start_offset <= ? AND ? < end_offset \
             ORDER BY extent_id ASC LIMIT 1",
        )
        .bind(stream_id.0)
        .bind(ExtentState::Sealed.as_u8())
        .bind(ExtentState::Flushed.as_u8())
        .bind(offset as i64)
        .bind(offset as i64)
        .fetch_optional(&self.pool)
        .await
        .context(DatabaseSnafu {
            message: "seek_extent (sealed)",
        })?;

        if let Some(r) = row {
            let ext = Self::map_extent_row(r);
            let replicas_with_state = self
                .get_replicas_with_node_state(stream_id, ext.epoch)
                .await?;
            let is_flushed_with_key = ext.state == ExtentState::Flushed && ext.s3_key.is_some();
            let replicas = self
                .resolve_seek_replicas(replicas_with_state, is_flushed_with_key)
                .await?;
            return Ok(Some(ExtentInfo {
                extent_id: ext.extent_id.0,
                start_offset: ext.start_offset,
                end_offset: ext.end_offset,
                epoch: ext.epoch,
                state: ext.state,
                replicas,
                s3_key: ext.s3_key,
                first_timestamp_ms: ext.first_timestamp_ms,
                max_timestamp_ms: ext.max_timestamp_ms,
            }));
        }

        // Fall back to the Active extent where start_offset <= offset and primary_ready = 1.
        let row = sqlx::query(
            "SELECT extent_id, stream_id, start_offset, end_offset, first_timestamp, max_timestamp, state, epoch, s3_key, primary_ready \
             FROM extent \
             WHERE stream_id = ? AND state = ? AND primary_ready = 1 AND start_offset <= ? \
             ORDER BY extent_id DESC LIMIT 1",
        )
        .bind(stream_id.0)
        .bind(ExtentState::Active.as_u8())
        .bind(offset as i64)
        .fetch_optional(&self.pool)
        .await
        .context(DatabaseSnafu {
            message: "seek_extent (active)",
        })?;

        if let Some(r) = row {
            let ext = Self::map_extent_row(r);
            let replicas = self
                .get_replicas_with_liveness(stream_id, ext.epoch)
                .await?;
            return Ok(Some(ExtentInfo {
                extent_id: ext.extent_id.0,
                start_offset: ext.start_offset,
                end_offset: ext.end_offset,
                epoch: ext.epoch,
                state: ext.state,
                replicas,
                s3_key: ext.s3_key,
                first_timestamp_ms: ext.first_timestamp_ms,
                max_timestamp_ms: ext.max_timestamp_ms,
            }));
        }

        // EOF fallback for `SealedOnly` streams (strictly when NO `Active` extent
        // exists, so unready `primary_ready = 0` Active successors remain hidden):
        // when `offset` sits exactly at the latest `Sealed`/`Flushed` extent's
        // `end_offset` (and `>= trim_offset`), return that extent so readers
        // observe a clean empty EOF rather than `InvalidOffset`.
        let tail_row = sqlx::query(
            "SELECT extent_id, stream_id, start_offset, end_offset, first_timestamp, max_timestamp, state, epoch, s3_key, primary_ready \
             FROM extent \
             WHERE stream_id = ? AND state IN (?, ?) AND primary_ready = 1 \
               AND NOT EXISTS ( \
                 SELECT 1 FROM extent a WHERE a.stream_id = ? AND a.state = ? \
               ) \
             ORDER BY extent_id DESC LIMIT 1",
        )
        .bind(stream_id.0)
        .bind(ExtentState::Sealed.as_u8())
        .bind(ExtentState::Flushed.as_u8())
        .bind(stream_id.0)
        .bind(ExtentState::Active.as_u8())
        .fetch_optional(&self.pool)
        .await
        .context(DatabaseSnafu {
            message: "seek_extent (sealed tail EOF)",
        })?;

        if let Some(r) = tail_row {
            let ext = Self::map_extent_row(r);
            if ext.end_offset == offset {
                let replicas_with_state = self
                    .get_replicas_with_node_state(stream_id, ext.epoch)
                    .await?;
                let is_flushed_with_key = ext.state == ExtentState::Flushed && ext.s3_key.is_some();
                let replicas = self
                    .resolve_seek_replicas(replicas_with_state, is_flushed_with_key)
                    .await?;
                return Ok(Some(ExtentInfo {
                    extent_id: ext.extent_id.0,
                    start_offset: ext.start_offset,
                    end_offset: ext.end_offset,
                    epoch: ext.epoch,
                    state: ext.state,
                    replicas,
                    s3_key: ext.s3_key,
                    first_timestamp_ms: ext.first_timestamp_ms,
                    max_timestamp_ms: ext.max_timestamp_ms,
                }));
            }
        }

        Ok(None)
    }

    /// Return `(timestamp_floor_ms, trim_offset, producer_state)` for a stream so newly
    /// registered epoch replicas inherit a monotonic `LogAppendTime` floor, retention GC
    /// `trim_offset`, and committed idempotent `ProducerStateTable` snapshot across failovers.
    pub async fn get_stream_epoch_bootstrap(
        &self,
        stream_id: StreamId,
    ) -> Result<(u64, u64, Option<bytes::Bytes>), StorageError> {
        let row = sqlx::query(
            "SELECT s.trim_offset, s.producer_state, \
                    (SELECT MAX(e.max_timestamp) FROM extent e \
                     WHERE e.stream_id = s.stream_id AND e.state IN (?, ?)) AS ts_floor \
             FROM stream s WHERE s.stream_id = ?",
        )
        .bind(ExtentState::Sealed.as_u8())
        .bind(ExtentState::Flushed.as_u8())
        .bind(stream_id.0)
        .fetch_optional(&self.pool)
        .await
        .context(DatabaseSnafu {
            message: "get_stream_epoch_bootstrap",
        })?;
        match row {
            Some(r) => {
                let trim_offset = r.get::<u64, _>("trim_offset");
                let ts_floor = r.get::<Option<u64>, _>("ts_floor").unwrap_or(0);
                let producer_state = r
                    .get::<Option<Vec<u8>>, _>("producer_state")
                    .filter(|v| !v.is_empty())
                    .map(bytes::Bytes::from);
                Ok((ts_floor, trim_offset, producer_state))
            }
            None => Ok((0, 0, None)),
        }
    }

    /// Return `(timestamp_floor_ms, trim_offset)` for a stream so newly registered
    /// epoch replicas inherit a monotonic `LogAppendTime` floor across failovers
    /// and the current retention GC `trim_offset`.
    pub async fn get_stream_timestamp_floor_and_trim(
        &self,
        stream_id: StreamId,
    ) -> Result<(u64, u64), StorageError> {
        let (ts_floor, trim_offset, _) = self.get_stream_epoch_bootstrap(stream_id).await?;
        Ok((ts_floor, trim_offset))
    }

    /// Resolve a target millisecond timestamp against StreamManager metadata.
    ///
    /// Returns `Ok(None)` if `stream_id` does not exist.
    /// Otherwise returns:
    /// 1. Earliest non-empty retained `Sealed`/`Flushed` extent with `max_timestamp >= target_ts`.
    ///    - If `target_ts <= ext.first_timestamp_ms && ext.start_offset >= trim_offset`, populates
    ///      `exact_match = Some((Offset(ext.start_offset), Some(ext.first_timestamp_ms)))` so the
    ///      client avoids any EN/S3 round-trip.
    /// 2. Otherwise the current `Active` extent (client queries Primary EN directly).
    /// 3. If no `Active` extent exists (e.g. `SealedOnly` backpressure or empty stream),
    ///    returns `exact_match = Some((Offset(tail.max(trim_offset)), None))`.
    pub async fn seek_timestamp(
        &self,
        stream_id: StreamId,
        target_ts: u64,
    ) -> Result<Option<SeekTimestampDbResult>, StorageError> {
        self.seek_timestamp_with_hook(stream_id, target_ts, || async {})
            .await
    }

    /// Internal/testable implementation of [`Self::seek_timestamp`] accepting an
    /// async hook invoked between the `Sealed`/`Flushed` query and the `Active`
    /// fallback query so integration tests can verify consistent-snapshot isolation
    /// against a concurrent rollover (`RB-002`).
    #[doc(hidden)]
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
        let mut conn = self.pool.acquire().await.context(DatabaseSnafu {
            message: "seek_timestamp (acquire)",
        })?;
        // Force REPEATABLE READ for this single read-only transaction so all
        // queries (trim_offset, Sealed/Flushed, Active, and tail fallback) observe
        // one consistent MVCC snapshot even on servers defaulting to READ-COMMITTED.
        sqlx::query("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ")
            .execute(&mut *conn)
            .await
            .context(DatabaseSnafu {
                message: "seek_timestamp (isolation)",
            })?;
        let mut tx = conn.begin().await.context(DatabaseSnafu {
            message: "seek_timestamp (begin)",
        })?;

        let trim_row = sqlx::query("SELECT trim_offset FROM stream WHERE stream_id = ?")
            .bind(stream_id.0)
            .fetch_optional(&mut *tx)
            .await
            .context(DatabaseSnafu {
                message: "seek_timestamp (trim_offset)",
            })?;
        let Some(trim_row) = trim_row else {
            tx.commit().await.context(DatabaseSnafu {
                message: "seek_timestamp (commit missing stream)",
            })?;
            return Ok(None);
        };
        let trim_offset = trim_row.get::<u64, _>("trim_offset");

        // 1. Earliest retained non-empty Sealed/Flushed extent with max_timestamp >= target_ts.
        let sealed_row = sqlx::query(
            "SELECT extent_id, stream_id, start_offset, end_offset, first_timestamp, max_timestamp, state, epoch, s3_key, primary_ready \
             FROM extent \
             WHERE stream_id = ? AND state IN (?, ?) AND primary_ready = 1 \
               AND end_offset > start_offset AND end_offset > ? \
               AND max_timestamp >= ? \
             ORDER BY extent_id ASC LIMIT 1",
        )
        .bind(stream_id.0)
        .bind(ExtentState::Sealed.as_u8())
        .bind(ExtentState::Flushed.as_u8())
        .bind(trim_offset as i64)
        .bind(target_ts)
        .fetch_optional(&mut *tx)
        .await
        .context(DatabaseSnafu {
            message: "seek_timestamp (sealed/flushed)",
        })?;

        if let Some(r) = sealed_row {
            tx.commit().await.context(DatabaseSnafu {
                message: "seek_timestamp (commit sealed)",
            })?;
            let ext = Self::map_extent_row(r);
            let replicas_with_state = self
                .get_replicas_with_node_state(stream_id, ext.epoch)
                .await?;
            let is_flushed_with_key = ext.state == ExtentState::Flushed && ext.s3_key.is_some();
            let replicas = self
                .resolve_seek_replicas(replicas_with_state, is_flushed_with_key)
                .await?;
            let exact_match =
                if target_ts <= ext.first_timestamp_ms && ext.start_offset >= trim_offset {
                    Some((Offset(ext.start_offset), Some(ext.first_timestamp_ms)))
                } else {
                    None
                };
            let info = ExtentInfo {
                extent_id: ext.extent_id.0,
                start_offset: ext.start_offset,
                end_offset: ext.end_offset,
                epoch: ext.epoch,
                state: ext.state,
                replicas,
                s3_key: ext.s3_key,
                first_timestamp_ms: ext.first_timestamp_ms,
                max_timestamp_ms: ext.max_timestamp_ms,
            };
            return Ok(Some(SeekTimestampDbResult {
                trim_offset,
                exact_match,
                extents: vec![info],
            }));
        }

        after_sealed_query().await;

        // 2. Fall back to the current Active extent (target_ts is in active epoch or tail).
        let active_row = sqlx::query(
            "SELECT extent_id, stream_id, start_offset, end_offset, first_timestamp, max_timestamp, state, epoch, s3_key, primary_ready \
             FROM extent \
             WHERE stream_id = ? AND state = ? AND primary_ready = 1 \
             ORDER BY extent_id DESC LIMIT 1",
        )
        .bind(stream_id.0)
        .bind(ExtentState::Active.as_u8())
        .fetch_optional(&mut *tx)
        .await
        .context(DatabaseSnafu {
            message: "seek_timestamp (active)",
        })?;

        if let Some(r) = active_row {
            tx.commit().await.context(DatabaseSnafu {
                message: "seek_timestamp (commit active)",
            })?;
            let ext = Self::map_extent_row(r);
            let replicas = self
                .get_replicas_with_liveness(stream_id, ext.epoch)
                .await?;
            let info = ExtentInfo {
                extent_id: ext.extent_id.0,
                start_offset: ext.start_offset,
                end_offset: ext.end_offset,
                epoch: ext.epoch,
                state: ext.state,
                replicas,
                s3_key: ext.s3_key,
                first_timestamp_ms: ext.first_timestamp_ms,
                max_timestamp_ms: ext.max_timestamp_ms,
            };
            return Ok(Some(SeekTimestampDbResult {
                trim_offset,
                exact_match: None,
                extents: vec![info],
            }));
        }

        // 3. No active extent (e.g. SealedOnly backpressure or empty stream): resolve tail offset.
        let max_end: u64 = sqlx::query(
            "SELECT COALESCE(MAX(end_offset), 0) AS max_end \
             FROM extent WHERE stream_id = ? AND primary_ready = 1",
        )
        .bind(stream_id.0)
        .fetch_one(&mut *tx)
        .await
        .context(DatabaseSnafu {
            message: "seek_timestamp (tail)",
        })?
        .try_get::<i64, _>("max_end")
        .unwrap_or(0)
        .max(0) as u64;

        tx.commit().await.context(DatabaseSnafu {
            message: "seek_timestamp (commit tail)",
        })?;

        Ok(Some(SeekTimestampDbResult {
            trim_offset,
            exact_match: Some((Offset(max_end.max(trim_offset)), None)),
            extents: Vec::new(),
        }))
    }

    // ── Node registry ──

    /// Register (or update) an ExtentNode node with its AZ and placement-group topology.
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

    /// Register (or update) an ExtentNode node including its per-process `incarnation_id`.
    ///
    /// If the same `node_id` reconnects with the **same** non-zero `incarnation_id`
    /// while `Draining`, its `Draining` state is preserved across transient TCP
    /// reconnects. When the node restarts with a **new** `incarnation_id` (e.g.
    /// after a rolling software upgrade), it automatically rejoins as `Alive`.
    pub async fn register_node_with_incarnation(
        &self,
        node_id: &str,
        addr: &str,
        heartbeat_interval_ms: u32,
        availability_zone: &str,
        placement_group: &str,
        incarnation_id: u64,
    ) -> Result<(), StorageError> {
        // If another node_id previously owned this exact addr, mark that stale
        // registration Dead so addr -> Alive/Draining node mapping remains unique.
        sqlx::query(
            "UPDATE node SET state = ? WHERE addr = ? AND node_id != ? AND state IN (?, ?)",
        )
        .bind(NodeState::Dead.as_u8())
        .bind(addr)
        .bind(node_id)
        .bind(NodeState::Alive.as_u8())
        .bind(NodeState::Draining.as_u8())
        .execute(&self.pool)
        .await
        .context(DatabaseSnafu {
            message: "expire stale node_id sharing addr",
        })?;

        // NOTE: In MySQL `ON DUPLICATE KEY UPDATE`, assignments are evaluated left-to-right.
        // `state` MUST appear before `incarnation_id` so the conditional compares against
        // the previously persisted `incarnation_id`.
        sqlx::query(
            "INSERT INTO node (node_id, addr, heartbeat_interval_ms, last_heartbeat, state, availability_zone, placement_group, incarnation_id) \
             VALUES (?, ?, ?, NOW(3), ?, ?, ?, ?) \
             ON DUPLICATE KEY UPDATE addr = VALUES(addr), \
             heartbeat_interval_ms = VALUES(heartbeat_interval_ms), \
             last_heartbeat = NOW(3), \
             state = IF(state = ? AND incarnation_id != 0 AND incarnation_id = VALUES(incarnation_id), state, VALUES(state)), \
             availability_zone = VALUES(availability_zone), \
             placement_group = VALUES(placement_group), \
             incarnation_id = VALUES(incarnation_id)",
        )
        .bind(node_id)
        .bind(addr)
        .bind(heartbeat_interval_ms as i32)
        .bind(NodeState::Alive.as_u8())
        .bind(availability_zone)
        .bind(placement_group)
        .bind(incarnation_id)
        .bind(NodeState::Draining.as_u8())
        .execute(&self.pool)
        .await
        .context(DatabaseSnafu {
            message: "register_node_with_incarnation",
        })?;
        Ok(())
    }

    /// Update heartbeat timestamp for a node and restore it to Alive if it was
    /// transiently marked Dead, ONLY when no other `Alive`/`Draining` `node_id`
    /// currently owns the same `addr` (`CARBON-013`).
    ///
    /// A `Draining` node refreshes `last_heartbeat` while strictly preserving
    /// `state = Draining` (never revived to `Alive` by heartbeats).
    ///
    /// Uses a two-step approach to avoid InnoDB deadlocks under concurrent
    /// heartbeats:
    /// 1. Fast path (steady state): point-lookup `UPDATE` on `PRIMARY KEY (node_id)`
    ///    guarded by `AND state IN (Alive, Draining)`, acquiring a single record lock
    ///    with no peer-row scan.
    /// 2. Slow path (node currently `Dead`, absent, or updated in the same ms):
    ///    non-locking lookup of `(addr, state)`, followed (only when `Dead`) by an
    ///    `addr`-scoped `SELECT ... WHERE addr = ? FOR UPDATE` + conditional revival
    ///    in a short transaction so concurrent same-`addr` revivals serialize on
    ///    `idx_node_addr` without locking unrelated nodes.
    pub async fn update_heartbeat(&self, node_id: &str) -> Result<(), StorageError> {
        let res = sqlx::query(
            "UPDATE node SET last_heartbeat = NOW(3) WHERE node_id = ? AND state IN (?, ?)",
        )
        .bind(node_id)
        .bind(NodeState::Alive.as_u8())
        .bind(NodeState::Draining.as_u8())
        .execute(&self.pool)
        .await
        .context(DatabaseSnafu {
            message: "update_heartbeat",
        })?;

        if res.rows_affected() > 0 {
            return Ok(());
        }

        let row = sqlx::query("SELECT addr, state FROM node WHERE node_id = ?")
            .bind(node_id)
            .fetch_optional(&self.pool)
            .await
            .context(DatabaseSnafu {
                message: "update_heartbeat lookup",
            })?;
        let Some(row) = row else {
            return Ok(());
        };
        let state = row.get::<i8, _>("state") as u8;
        if state == NodeState::Alive.as_u8() || state == NodeState::Draining.as_u8() {
            return Ok(());
        }
        let addr: String = row.get("addr");

        let mut conn = self.pool.acquire().await.context(DatabaseSnafu {
            message: "update_heartbeat acquire connection",
        })?;
        let mut tx = conn.begin().await.context(DatabaseSnafu {
            message: "update_heartbeat begin transaction",
        })?;

        let rows = sqlx::query("SELECT node_id, state FROM node WHERE addr = ? FOR UPDATE")
            .bind(&addr)
            .fetch_all(&mut *tx)
            .await
            .context(DatabaseSnafu {
                message: "update_heartbeat lock addr rows",
            })?;

        let self_is_dead = rows.iter().any(|r| {
            r.get::<String, _>("node_id") == node_id
                && r.get::<i8, _>("state") as u8 == NodeState::Dead.as_u8()
        });
        let active_peer_exists = rows.iter().any(|r| {
            let st = r.get::<i8, _>("state") as u8;
            r.get::<String, _>("node_id") != node_id
                && (st == NodeState::Alive.as_u8() || st == NodeState::Draining.as_u8())
        });

        if self_is_dead && !active_peer_exists {
            sqlx::query("UPDATE node SET last_heartbeat = NOW(3), state = ? WHERE node_id = ?")
                .bind(NodeState::Alive.as_u8())
                .bind(node_id)
                .execute(&mut *tx)
                .await
                .context(DatabaseSnafu {
                    message: "update_heartbeat revive",
                })?;
        }

        tx.commit().await.context(DatabaseSnafu {
            message: "update_heartbeat commit",
        })?;
        Ok(())
    }

    /// Get all alive nodes (eligible for new placements; excludes `Draining` and `Dead`).
    pub async fn get_alive_nodes(&self) -> Result<Vec<NodeRow>, StorageError> {
        let rows = sqlx::query(
            "SELECT node_id, addr, heartbeat_interval_ms, state, availability_zone, placement_group, \
                    incarnation_id, \
                    CAST(FLOOR(UNIX_TIMESTAMP(last_heartbeat) * 1000) AS SIGNED) AS last_heartbeat_ms \
             FROM node WHERE state = ?",
        )
        .bind(NodeState::Alive.as_u8())
        .fetch_all(&self.pool)
        .await
        .context(DatabaseSnafu {
            message: "get_alive_nodes",
        })?;

        Ok(rows.into_iter().map(Self::map_node_row).collect())
    }

    /// Get nodes whose last_heartbeat is older than 1.5x their declared interval
    /// using millisecond-accurate `NOW(3)` / `MICROSECOND` arithmetic.
    /// Includes both `Alive` and `Draining` nodes so a node that crashes or is
    /// forcefully reclaimed mid-drain transitions to `Dead`.
    pub async fn get_expired_nodes(&self) -> Result<Vec<NodeRow>, StorageError> {
        let rows = sqlx::query(
            "SELECT node_id, addr, heartbeat_interval_ms, state, availability_zone, placement_group \
             FROM node \
             WHERE state IN (?, ?) \
             AND last_heartbeat < NOW(3) - INTERVAL (heartbeat_interval_ms * 1500) MICROSECOND",
        )
        .bind(NodeState::Alive.as_u8())
        .bind(NodeState::Draining.as_u8())
        .fetch_all(&self.pool)
        .await
        .context(DatabaseSnafu {
            message: "get_expired_nodes",
        })?;

        Ok(rows.into_iter().map(Self::map_node_row).collect())
    }

    /// Mark a node as dead.
    pub async fn mark_node_dead(&self, node_id: &str) -> Result<(), StorageError> {
        sqlx::query("UPDATE node SET state = ? WHERE node_id = ?")
            .bind(NodeState::Dead.as_u8())
            .bind(node_id)
            .execute(&self.pool)
            .await
            .context(DatabaseSnafu {
                message: "mark_node_dead",
            })?;
        Ok(())
    }

    /// Resolve a node by `node_id` first, falling back to `addr` (preferring an
    /// `Alive` or `Draining` registration over historical `Dead` rows).
    pub async fn resolve_node(&self, target: &str) -> Result<Option<NodeRow>, StorageError> {
        let by_id = sqlx::query(
            "SELECT node_id, addr, heartbeat_interval_ms, state, availability_zone, placement_group \
             FROM node WHERE node_id = ?",
        )
        .bind(target)
        .fetch_optional(&self.pool)
        .await
        .context(DatabaseSnafu {
            message: "resolve_node (by node_id)",
        })?;
        if let Some(row) = by_id {
            return Ok(Some(Self::map_node_row(row)));
        }

        let by_addr = sqlx::query(
            "SELECT node_id, addr, heartbeat_interval_ms, state, availability_zone, placement_group \
             FROM node WHERE addr = ? \
             ORDER BY CASE WHEN state IN (?, ?) THEN 0 ELSE 1 END, last_heartbeat DESC",
        )
        .bind(target)
        .bind(NodeState::Alive.as_u8())
        .bind(NodeState::Draining.as_u8())
        .fetch_all(&self.pool)
        .await
        .context(DatabaseSnafu {
            message: "resolve_node (by addr)",
        })?;

        let live_matches: Vec<NodeRow> = by_addr
            .iter()
            .filter(|r| {
                let st = r.get::<i8, _>("state") as u8;
                st == NodeState::Alive.as_u8() || st == NodeState::Draining.as_u8()
            })
            .map(|r| NodeRow {
                node_id: r.get("node_id"),
                addr: r.get("addr"),
                heartbeat_interval_ms: r.get("heartbeat_interval_ms"),
                state: NodeState::from_u8(r.get::<i8, _>("state") as u8)
                    .unwrap_or(NodeState::Unspecified),
                availability_zone: r.get("availability_zone"),
                placement_group: r.get("placement_group"),
                incarnation_id: 0,
                last_heartbeat_ms: 0,
            })
            .collect();
        if live_matches.len() > 1 {
            return Err(InternalSnafu {
                message: format!(
                    "ambiguous node address '{target}' matched {} active registrations; specify node_id",
                    live_matches.len()
                ),
            }
            .build());
        }
        if let Some(first) = live_matches.into_iter().next() {
            return Ok(Some(first));
        }

        Ok(by_addr.into_iter().next().map(Self::map_node_row))
    }

    /// Transition an `Alive` node to `Draining` (idempotent if already `Draining`).
    /// Rejects `Dead` or unknown nodes with a clear error.
    pub async fn mark_node_draining(&self, node_id: &str) -> Result<NodeRow, StorageError> {
        let mut conn = self.pool.acquire().await.context(DatabaseSnafu {
            message: "mark_node_draining acquire connection",
        })?;
        let mut tx = conn.begin().await.context(DatabaseSnafu {
            message: "mark_node_draining begin transaction",
        })?;

        let row = sqlx::query(
            "SELECT node_id, addr, heartbeat_interval_ms, state, availability_zone, placement_group \
             FROM node WHERE node_id = ? FOR UPDATE",
        )
        .bind(node_id)
        .fetch_optional(&mut *tx)
        .await
        .context(DatabaseSnafu {
            message: "mark_node_draining select",
        })?;

        let Some(row) = row else {
            return Err(InternalSnafu {
                message: format!("extent node '{node_id}' not found"),
            }
            .build());
        };
        let mut node = Self::map_node_row(row);
        match node.state {
            NodeState::Alive => {
                sqlx::query("UPDATE node SET state = ? WHERE node_id = ?")
                    .bind(NodeState::Draining.as_u8())
                    .bind(node_id)
                    .execute(&mut *tx)
                    .await
                    .context(DatabaseSnafu {
                        message: "mark_node_draining update",
                    })?;
                node.state = NodeState::Draining;
            }
            NodeState::Draining => {}
            other => {
                return Err(InternalSnafu {
                    message: format!(
                        "cannot isolate node '{node_id}' in state {} (expected Alive or Draining)",
                        other
                    ),
                }
                .build());
            }
        }

        tx.commit().await.context(DatabaseSnafu {
            message: "mark_node_draining commit",
        })?;
        Ok(node)
    }

    /// Transition a `Draining` node back to `Alive` (idempotent if already `Alive`).
    /// Rejects `Dead` or unknown nodes, and refuses revival if another `Alive`/`Draining`
    /// node currently owns the same `addr`.
    pub async fn mark_node_alive_from_draining(
        &self,
        node_id: &str,
    ) -> Result<NodeRow, StorageError> {
        let mut conn = self.pool.acquire().await.context(DatabaseSnafu {
            message: "mark_node_alive_from_draining acquire connection",
        })?;
        let mut tx = conn.begin().await.context(DatabaseSnafu {
            message: "mark_node_alive_from_draining begin transaction",
        })?;

        let row = sqlx::query(
            "SELECT node_id, addr, heartbeat_interval_ms, state, availability_zone, placement_group \
             FROM node WHERE node_id = ? FOR UPDATE",
        )
        .bind(node_id)
        .fetch_optional(&mut *tx)
        .await
        .context(DatabaseSnafu {
            message: "mark_node_alive_from_draining select",
        })?;

        let Some(row) = row else {
            return Err(InternalSnafu {
                message: format!("extent node '{node_id}' not found"),
            }
            .build());
        };
        let mut node = Self::map_node_row(row);
        match node.state {
            NodeState::Alive => {}
            NodeState::Draining => {
                let peers =
                    sqlx::query("SELECT node_id, state FROM node WHERE addr = ? FOR UPDATE")
                        .bind(&node.addr)
                        .fetch_all(&mut *tx)
                        .await
                        .context(DatabaseSnafu {
                            message: "mark_node_alive_from_draining lock addr peers",
                        })?;
                let peer_conflict = peers.iter().any(|r| {
                    let st = r.get::<i8, _>("state") as u8;
                    r.get::<String, _>("node_id") != node_id
                        && (st == NodeState::Alive.as_u8() || st == NodeState::Draining.as_u8())
                });
                if peer_conflict {
                    return Err(InternalSnafu {
                        message: format!(
                            "cannot unisolate node '{node_id}': another active node already owns addr {}",
                            node.addr
                        ),
                    }
                    .build());
                }
                sqlx::query("UPDATE node SET state = ?, last_heartbeat = NOW(3) WHERE node_id = ?")
                    .bind(NodeState::Alive.as_u8())
                    .bind(node_id)
                    .execute(&mut *tx)
                    .await
                    .context(DatabaseSnafu {
                        message: "mark_node_alive_from_draining update",
                    })?;
                node.state = NodeState::Alive;
            }
            other => {
                return Err(InternalSnafu {
                    message: format!(
                        "cannot unisolate node '{node_id}' in state {} (expected Draining or Alive)",
                        other
                    ),
                }
                .build());
            }
        }

        tx.commit().await.context(DatabaseSnafu {
            message: "mark_node_alive_from_draining commit",
        })?;
        Ok(node)
    }

    /// Return distinct `(stream_id, epoch)` pairs for `Active` extents that have a
    /// matching-incarnation replica hosted on a live (`Alive` or `Draining`) node
    /// at `node_addr` (Primary or Secondary).
    pub async fn get_active_streams_on_node(
        &self,
        node_addr: &str,
    ) -> Result<Vec<(StreamId, Epoch)>, StorageError> {
        let rows = sqlx::query(
            "SELECT DISTINCT e.stream_id, e.epoch \
             FROM extent e \
             INNER JOIN stream_replica r ON e.stream_id = r.stream_id AND e.epoch = r.epoch \
             INNER JOIN node n ON r.node_addr = n.addr AND n.state IN (?, ?) \
             WHERE r.node_addr = ? \
               AND e.state = ? \
               AND (r.node_incarnation = 0 OR r.node_incarnation = n.incarnation_id) \
             ORDER BY e.stream_id ASC",
        )
        .bind(NodeState::Alive.as_u8())
        .bind(NodeState::Draining.as_u8())
        .bind(node_addr)
        .bind(ExtentState::Active.as_u8())
        .fetch_all(&self.pool)
        .await
        .context(DatabaseSnafu {
            message: "get_active_streams_on_node",
        })?;

        Ok(rows
            .into_iter()
            .map(|r| {
                (
                    StreamId(r.get::<u32, _>("stream_id")),
                    Epoch(r.get::<i32, _>("epoch") as u32),
                )
            })
            .collect())
    }

    /// Return distinct `(stream_id, epoch)` pairs for `Active` extents that have any
    /// matching-incarnation replica on a `Draining` node (used by `heartbeat_checker`
    /// as the background self-healing sweep).
    pub async fn get_active_streams_on_draining_nodes(
        &self,
    ) -> Result<Vec<(StreamId, Epoch)>, StorageError> {
        let rows = sqlx::query(
            "SELECT DISTINCT e.stream_id, e.epoch \
             FROM extent e \
             INNER JOIN stream_replica r ON e.stream_id = r.stream_id AND e.epoch = r.epoch \
             INNER JOIN node n ON r.node_addr = n.addr AND n.state = ? \
             WHERE e.state = ? \
               AND (r.node_incarnation = 0 OR r.node_incarnation = n.incarnation_id) \
             ORDER BY e.stream_id ASC",
        )
        .bind(NodeState::Draining.as_u8())
        .bind(ExtentState::Active.as_u8())
        .fetch_all(&self.pool)
        .await
        .context(DatabaseSnafu {
            message: "get_active_streams_on_draining_nodes",
        })?;

        Ok(rows
            .into_iter()
            .map(|r| {
                (
                    StreamId(r.get::<u32, _>("stream_id")),
                    Epoch(r.get::<i32, _>("epoch") as u32),
                )
            })
            .collect())
    }

    /// Check whether any replica of `(stream_id, epoch)` currently resides on a
    /// `Draining` node (used by `repair_unready_extents`).
    pub async fn has_draining_replica(
        &self,
        stream_id: StreamId,
        epoch: Epoch,
    ) -> Result<bool, StorageError> {
        let row = sqlx::query(
            "SELECT 1 \
             FROM stream_replica r \
             INNER JOIN node n ON r.node_addr = n.addr AND n.state = ? \
             WHERE r.stream_id = ? AND r.epoch = ? \
             LIMIT 1",
        )
        .bind(NodeState::Draining.as_u8())
        .bind(stream_id.0)
        .bind(epoch.0 as i32)
        .fetch_optional(&self.pool)
        .await
        .context(DatabaseSnafu {
            message: "has_draining_replica",
        })?;
        Ok(row.is_some())
    }

    /// Return non-empty `Sealed` (unflushed) S3 extents that have a matching-incarnation
    /// replica on a live (`Alive` or `Draining`) node at `node_addr`.
    pub async fn get_unflushed_sealed_s3_extents_on_node(
        &self,
        node_addr: &str,
    ) -> Result<Vec<StaleExtentRow>, StorageError> {
        let rows = sqlx::query(
            "SELECT DISTINCT e.stream_id, e.extent_id, e.epoch, e.start_offset, e.end_offset \
             FROM extent e \
             INNER JOIN stream s ON e.stream_id = s.stream_id \
             INNER JOIN stream_replica r ON e.stream_id = r.stream_id AND e.epoch = r.epoch \
             INNER JOIN node n ON r.node_addr = n.addr AND n.state IN (?, ?) \
             WHERE r.node_addr = ? \
               AND s.storage_class = 0 \
               AND e.state = ? \
               AND e.start_offset < e.end_offset \
               AND (r.node_incarnation = 0 OR r.node_incarnation = n.incarnation_id) \
             ORDER BY e.stream_id ASC, e.extent_id ASC",
        )
        .bind(NodeState::Alive.as_u8())
        .bind(NodeState::Draining.as_u8())
        .bind(node_addr)
        .bind(ExtentState::Sealed.as_u8())
        .fetch_all(&self.pool)
        .await
        .context(DatabaseSnafu {
            message: "get_unflushed_sealed_s3_extents_on_node",
        })?;

        Ok(rows
            .into_iter()
            .map(|row| StaleExtentRow {
                stream_id: StreamId(row.get::<u32, _>("stream_id")),
                extent_id: ExtentId(row.get::<i64, _>("extent_id") as u32),
                epoch: Epoch(row.get::<i32, _>("epoch") as u32),
                start_offset: row.get::<i64, _>("start_offset") as u64,
                end_offset: row.get::<i64, _>("end_offset") as u64,
            })
            .collect())
    }

    /// Check whether a specific node is currently in `Draining` state.
    pub async fn is_node_draining(&self, node_id: &str) -> Result<bool, StorageError> {
        let row = sqlx::query("SELECT 1 FROM node WHERE node_id = ? AND state = ? LIMIT 1")
            .bind(node_id)
            .bind(NodeState::Draining.as_u8())
            .fetch_optional(&self.pool)
            .await
            .context(DatabaseSnafu {
                message: "is_node_draining",
            })?;
        Ok(row.is_some())
    }

    /// Check whether any registered node is currently in `Draining` state.
    pub async fn has_any_draining_node(&self) -> Result<bool, StorageError> {
        let row = sqlx::query("SELECT 1 FROM node WHERE state = ? LIMIT 1")
            .bind(NodeState::Draining.as_u8())
            .fetch_optional(&self.pool)
            .await
            .context(DatabaseSnafu {
                message: "has_any_draining_node",
            })?;
        Ok(row.is_some())
    }

    /// Describe one node (matched by `node_id` or `addr`) or all registered nodes,
    /// including heartbeat age, live metrics, active Primary/Secondary counts,
    /// unflushed sealed S3 extent counts, and per-node drain safety status.
    ///
    /// Uses constant-count bulk grouped SQL queries (no per-node N+1 scans).
    pub async fn describe_nodes(
        &self,
        target: Option<&str>,
    ) -> Result<Vec<NodeDetail>, StorageError> {
        let target_id: Option<String> = match target.filter(|t| !t.is_empty()) {
            Some(t) => match self.resolve_node(t).await? {
                Some(n) => Some(n.node_id),
                None => return Ok(Vec::new()),
            },
            None => None,
        };

        let node_rows = if let Some(ref nid) = target_id {
            sqlx::query(
                "SELECT node_id, addr, heartbeat_interval_ms, state, availability_zone, \
                        placement_group, incarnation_id, \
                        GREATEST(0, COALESCE(TIMESTAMPDIFF(MICROSECOND, last_heartbeat, NOW(3)), 0)) AS hb_age_us \
                 FROM node WHERE node_id = ?",
            )
            .bind(nid)
            .fetch_all(&self.pool)
            .await
        } else {
            sqlx::query(
                "SELECT node_id, addr, heartbeat_interval_ms, state, availability_zone, \
                        placement_group, incarnation_id, \
                        GREATEST(0, COALESCE(TIMESTAMPDIFF(MICROSECOND, last_heartbeat, NOW(3)), 0)) AS hb_age_us \
                 FROM node ORDER BY node_id ASC",
            )
            .fetch_all(&self.pool)
            .await
        }
        .context(DatabaseSnafu {
            message: "describe_nodes (nodes)",
        })?;

        if node_rows.is_empty() {
            return Ok(Vec::new());
        }

        let all_metrics = self.get_all_node_metrics().await?;

        // Total strictly-`Alive` node count for Model 1 Secondary evacuation safety.
        let total_alive_nodes: i64 =
            sqlx::query("SELECT COUNT(*) AS cnt FROM node WHERE state = ?")
                .bind(NodeState::Alive.as_u8())
                .fetch_one(&self.pool)
                .await
                .context(DatabaseSnafu {
                    message: "describe_nodes (total alive nodes)",
                })?
                .get::<i64, _>("cnt")
                .max(0);

        // Active Primary / Secondary counts per live/draining node_id.
        let active_rows = sqlx::query(
            "SELECT n.node_id, \
                    CAST(SUM(CASE WHEN r.role = 0 THEN 1 ELSE 0 END) AS SIGNED) AS primary_cnt, \
                    CAST(SUM(CASE WHEN r.role > 0 THEN 1 ELSE 0 END) AS SIGNED) AS secondary_cnt \
             FROM extent e \
             INNER JOIN stream_replica r ON e.stream_id = r.stream_id AND e.epoch = r.epoch \
             INNER JOIN node n ON r.node_addr = n.addr AND n.state IN (?, ?) \
             WHERE e.state = ? \
               AND (r.node_incarnation = 0 OR r.node_incarnation = n.incarnation_id) \
             GROUP BY n.node_id",
        )
        .bind(NodeState::Alive.as_u8())
        .bind(NodeState::Draining.as_u8())
        .bind(ExtentState::Active.as_u8())
        .fetch_all(&self.pool)
        .await
        .context(DatabaseSnafu {
            message: "describe_nodes (active counts)",
        })?;
        let mut active_counts: HashMap<String, (u32, u32)> = HashMap::new();
        for r in active_rows {
            let nid: String = r.get("node_id");
            let p = r.get::<i64, _>("primary_cnt").max(0) as u32;
            let s = r.get::<i64, _>("secondary_cnt").max(0) as u32;
            active_counts.insert(nid, (p, s));
        }

        // Blocking active Secondary counts per node (across BOTH S3 and Memory
        // streams — Model 1): an active Secondary on `target` is non-blocking
        // ONLY when no spare strictly-`Alive` node exists (`cluster_alive_excl < RF`),
        // the stream's Primary is strictly `Alive`, and surviving strictly-`Alive`
        // copies excluding `target` satisfy write quorum (`>= FLOOR(RF / 2) + 1`).
        let blocking_sec_rows = sqlx::query(
            "SELECT target.node_id, COUNT(*) AS blocking_cnt \
             FROM ( \
               SELECT e.stream_id, e.extent_id, e.epoch, s.replication_factor, \
                      COALESCE(SUM(CASE \
                        WHEN n.state = ? \
                         AND (r.node_incarnation = 0 OR r.node_incarnation = n.incarnation_id) \
                        THEN 1 ELSE 0 END), 0) AS strictly_alive_copies, \
                      COALESCE(MAX(CASE \
                        WHEN r.role = 0 AND n.state = ? \
                         AND (r.node_incarnation = 0 OR r.node_incarnation = n.incarnation_id) \
                        THEN 1 ELSE 0 END), 0) AS strictly_alive_primary \
               FROM extent e \
               INNER JOIN stream s ON e.stream_id = s.stream_id \
               LEFT JOIN stream_replica r ON e.stream_id = r.stream_id AND e.epoch = r.epoch \
               LEFT JOIN node n ON r.node_addr = n.addr AND n.state = ? \
               WHERE e.state = ? \
               GROUP BY e.stream_id, e.extent_id, e.epoch, s.replication_factor \
             ) AS ext_health \
             INNER JOIN stream_replica tr \
               ON tr.stream_id = ext_health.stream_id \
              AND tr.epoch = ext_health.epoch \
              AND tr.role > 0 \
             INNER JOIN node target \
               ON tr.node_addr = target.addr \
              AND target.state IN (?, ?) \
              AND (tr.node_incarnation = 0 OR tr.node_incarnation = target.incarnation_id) \
             WHERE NOT ( \
               (? - CASE WHEN target.state = ? THEN 1 ELSE 0 END) < ext_health.replication_factor \
               AND ext_health.strictly_alive_primary = 1 \
               AND (ext_health.strictly_alive_copies - CASE WHEN target.state = ? THEN 1 ELSE 0 END) \
                   >= FLOOR(ext_health.replication_factor / 2) + 1 \
             ) \
             GROUP BY target.node_id",
        )
        .bind(NodeState::Alive.as_u8())
        .bind(NodeState::Alive.as_u8())
        .bind(NodeState::Alive.as_u8())
        .bind(ExtentState::Active.as_u8())
        .bind(NodeState::Alive.as_u8())
        .bind(NodeState::Draining.as_u8())
        .bind(total_alive_nodes)
        .bind(NodeState::Alive.as_u8())
        .bind(NodeState::Alive.as_u8())
        .fetch_all(&self.pool)
        .await
        .context(DatabaseSnafu {
            message: "describe_nodes (blocking active secondaries)",
        })?;
        let mut blocking_secondary_counts: HashMap<String, u32> = HashMap::new();
        for r in blocking_sec_rows {
            let nid: String = r.get("node_id");
            let cnt = r.get::<i64, _>("blocking_cnt").max(0) as u32;
            blocking_secondary_counts.insert(nid, cnt);
        }

        // Unflushed non-empty Sealed S3 extents per live/draining node_id, plus
        // the subset that blocks draining `target`:
        // - any sealed S3 extent where `target` is Primary (`role = 0`, owns the upload), OR
        // - any sealed S3 extent where fewer than 2 strictly-`Alive` copies remain
        //   without `target` (preventing single-copy exposure on `N = 2, RF = 2`,
        //   while avoiding livelock on hot `N = 3, RF = 3` streams where `target`
        //   is a skipped Secondary and 2 strictly-`Alive` peers hold every extent).
        let sealed_rows = sqlx::query(
            "SELECT target.node_id, \
                    COUNT(DISTINCT CONCAT(ext_sealed.stream_id, ':', ext_sealed.extent_id)) AS sealed_cnt, \
                    COUNT(DISTINCT CASE \
                      WHEN tr.role = 0 \
                        OR (ext_sealed.strictly_alive_copies - CASE WHEN target.state = ? THEN 1 ELSE 0 END) < 2 \
                      THEN CONCAT(ext_sealed.stream_id, ':', ext_sealed.extent_id) \
                    END) AS blocking_sealed_cnt \
             FROM ( \
               SELECT e.stream_id, e.extent_id, e.epoch, \
                      COALESCE(SUM(CASE \
                        WHEN n.state = ? \
                         AND (r.node_incarnation = 0 OR r.node_incarnation = n.incarnation_id) \
                        THEN 1 ELSE 0 END), 0) AS strictly_alive_copies \
               FROM extent e \
               INNER JOIN stream s ON e.stream_id = s.stream_id \
               LEFT JOIN stream_replica r ON e.stream_id = r.stream_id AND e.epoch = r.epoch \
               LEFT JOIN node n ON r.node_addr = n.addr AND n.state = ? \
               WHERE s.storage_class = 0 \
                 AND e.state = ? \
                 AND e.start_offset < e.end_offset \
               GROUP BY e.stream_id, e.extent_id, e.epoch \
             ) AS ext_sealed \
             INNER JOIN stream_replica tr \
               ON tr.stream_id = ext_sealed.stream_id AND tr.epoch = ext_sealed.epoch \
             INNER JOIN node target \
               ON tr.node_addr = target.addr AND target.state IN (?, ?) \
              AND (tr.node_incarnation = 0 OR tr.node_incarnation = target.incarnation_id) \
             GROUP BY target.node_id",
        )
        .bind(NodeState::Alive.as_u8())
        .bind(NodeState::Alive.as_u8())
        .bind(NodeState::Alive.as_u8())
        .bind(ExtentState::Sealed.as_u8())
        .bind(NodeState::Alive.as_u8())
        .bind(NodeState::Draining.as_u8())
        .fetch_all(&self.pool)
        .await
        .context(DatabaseSnafu {
            message: "describe_nodes (sealed counts)",
        })?;
        let mut sealed_counts: HashMap<String, (u32, u32)> = HashMap::new();
        for r in sealed_rows {
            let nid: String = r.get("node_id");
            let cnt = r.get::<i64, _>("sealed_cnt").max(0) as u32;
            let blocking = r.get::<i64, _>("blocking_sealed_cnt").max(0) as u32;
            sealed_counts.insert(nid, (cnt, blocking));
        }

        // Bulk sealed S3 at-risk counts in 1 grouped scan:
        // An extent has 0 remaining copies when excluding `X` iff it already has
        // 0 live copies (`owner_node = ''`) OR has exactly 1 live copy owned by `X`.
        let at_risk_rows = sqlx::query(
            "SELECT owner_node, COUNT(*) AS cnt FROM ( \
               SELECT CASE WHEN alive_copies = 1 THEN COALESCE(sole_node_id, '') ELSE '' END AS owner_node \
               FROM ( \
                 SELECT e.stream_id, e.extent_id, \
                        COALESCE(SUM(CASE \
                          WHEN n.state = ? \
                           AND (r.node_incarnation = 0 OR r.node_incarnation = n.incarnation_id) \
                          THEN 1 ELSE 0 END), 0) AS alive_copies, \
                        MIN(CASE \
                          WHEN n.state = ? \
                           AND (r.node_incarnation = 0 OR r.node_incarnation = n.incarnation_id) \
                          THEN n.node_id ELSE NULL END) AS sole_node_id \
                 FROM extent e \
                 INNER JOIN stream s ON e.stream_id = s.stream_id \
                 LEFT JOIN stream_replica r ON e.stream_id = r.stream_id AND e.epoch = r.epoch \
                 LEFT JOIN node n ON r.node_addr = n.addr AND n.state = ? \
                 WHERE s.storage_class = 0 \
                   AND e.state = ? \
                   AND e.start_offset < e.end_offset \
                 GROUP BY e.stream_id, e.extent_id \
                 HAVING alive_copies <= 1 \
               ) AS single_or_zero \
             ) AS grouped \
             GROUP BY owner_node",
        )
        .bind(NodeState::Alive.as_u8())
        .bind(NodeState::Alive.as_u8())
        .bind(NodeState::Alive.as_u8())
        .bind(ExtentState::Sealed.as_u8())
        .fetch_all(&self.pool)
        .await
        .context(DatabaseSnafu {
            message: "describe_nodes (at-risk sealed s3)",
        })?;
        let mut global_zero_copy_sealed: u64 = 0;
        let mut sole_owner_sealed: HashMap<String, u64> = HashMap::new();
        for r in at_risk_rows {
            let owner: String = r.get("owner_node");
            let cnt = r.get::<i64, _>("cnt").max(0) as u64;
            if owner.is_empty() {
                global_zero_copy_sealed += cnt;
            } else {
                sole_owner_sealed.insert(owner, cnt);
            }
        }

        // Bulk count of cluster-wide already-degraded/unready Active S3 extents (1 scan).
        // When a node has `active_primary_count == 0 && active_secondary_count == 0`,
        // it hosts no active extents, so excluding it affects active safety iff
        // `global_degraded_active > 0`.
        let degraded_active_row = sqlx::query(
            "SELECT COUNT(*) AS cnt FROM ( \
               SELECT e.stream_id, e.extent_id, e.primary_ready, s.replication_factor, \
                      COALESCE(SUM(CASE \
                        WHEN n.state = ? \
                         AND (r.node_incarnation = 0 OR r.node_incarnation = n.incarnation_id) \
                        THEN 1 ELSE 0 END), 0) AS alive_copies \
               FROM extent e \
               INNER JOIN stream s ON e.stream_id = s.stream_id \
               LEFT JOIN stream_replica r ON e.stream_id = r.stream_id AND e.epoch = r.epoch \
               LEFT JOIN node n ON r.node_addr = n.addr AND n.state = ? \
               WHERE s.storage_class = 0 \
                 AND e.state = ? \
               GROUP BY e.stream_id, e.extent_id, e.primary_ready, s.replication_factor \
               HAVING e.primary_ready = 0 \
                   OR (s.replication_factor >= 2 AND alive_copies < FLOOR(s.replication_factor / 2) + 1) \
             ) AS degraded",
        )
        .bind(NodeState::Alive.as_u8())
        .bind(NodeState::Alive.as_u8())
        .bind(ExtentState::Active.as_u8())
        .fetch_one(&self.pool)
        .await
        .context(DatabaseSnafu {
            message: "describe_nodes (degraded active s3)",
        })?;
        let global_degraded_active = degraded_active_row.get::<i64, _>("cnt").max(0) as u64;

        let mut details = Vec::with_capacity(node_rows.len());
        for r in node_rows {
            let node_id: String = r.get("node_id");
            let addr: String = r.get("addr");
            let heartbeat_interval_ms = r.get::<i32, _>("heartbeat_interval_ms").max(0) as u32;
            let state_val = r.get::<i8, _>("state") as u8;
            let state = NodeState::from_u8(state_val).unwrap_or(NodeState::Unspecified);
            let availability_zone: String = r.get("availability_zone");
            let placement_group: String = r.get("placement_group");
            let incarnation_id: u64 = r.get("incarnation_id");
            let hb_age_us = r.get::<i64, _>("hb_age_us").max(0) as u64;
            let last_heartbeat_age_ms = hb_age_us / 1000;

            let (active_primary_count, active_secondary_count) =
                active_counts.get(&node_id).copied().unwrap_or((0, 0));
            let blocking_secondary_count = blocking_secondary_counts
                .get(&node_id)
                .copied()
                .unwrap_or(0);
            let (unflushed_sealed_s3_count, blocking_sealed_s3_count) =
                sealed_counts.get(&node_id).copied().unwrap_or((0, 0));

            let (at_risk_sealed_s3_count, drain_safe) = if state == NodeState::Dead {
                (global_zero_copy_sealed, false)
            } else {
                let at_risk =
                    global_zero_copy_sealed + sole_owner_sealed.get(&node_id).copied().unwrap_or(0);
                let safe = at_risk == 0
                    && global_degraded_active == 0
                    && active_primary_count == 0
                    && blocking_secondary_count == 0
                    && blocking_sealed_s3_count == 0;
                (at_risk, safe)
            };

            details.push(NodeDetail {
                metrics: all_metrics.get(&node_id).copied(),
                node_id,
                addr,
                state,
                availability_zone,
                placement_group,
                incarnation_id,
                heartbeat_interval_ms,
                last_heartbeat_age_ms,
                active_primary_count,
                active_secondary_count,
                unflushed_sealed_s3_count,
                at_risk_sealed_s3_count,
                drain_safe,
            });
        }

        Ok(details)
    }

    // ── Node metrics persistence ──

    /// Persist runtime metrics for a node (called on every heartbeat).
    pub async fn persist_node_metrics(
        &self,
        node_id: &str,
        metrics: &NodeMetrics,
    ) -> Result<(), StorageError> {
        sqlx::query(
            "INSERT INTO node_metrics \
             (node_id, available_memory_bytes, total_memory_bytes, \
              appends_per_sec, active_extent_count, bytes_written_per_sec) \
             VALUES (?, ?, ?, ?, ?, ?) \
             ON DUPLICATE KEY UPDATE \
               available_memory_bytes = VALUES(available_memory_bytes), \
               total_memory_bytes = VALUES(total_memory_bytes), \
               appends_per_sec = VALUES(appends_per_sec), \
               active_extent_count = VALUES(active_extent_count), \
               bytes_written_per_sec = VALUES(bytes_written_per_sec)",
        )
        .bind(node_id)
        .bind(metrics.available_memory_bytes)
        .bind(metrics.total_memory_bytes)
        .bind(metrics.appends_per_sec)
        .bind(metrics.active_extent_count)
        .bind(metrics.bytes_written_per_sec)
        .execute(&self.pool)
        .await
        .context(DatabaseSnafu {
            message: "persist_node_metrics",
        })?;
        Ok(())
    }

    /// Load all node metrics from the database (for load-aware placement).
    pub async fn get_all_node_metrics(&self) -> Result<HashMap<String, NodeMetrics>, StorageError> {
        let rows = sqlx::query(
            "SELECT node_id, available_memory_bytes, total_memory_bytes, \
                    appends_per_sec, active_extent_count, bytes_written_per_sec \
             FROM node_metrics",
        )
        .fetch_all(&self.pool)
        .await
        .context(DatabaseSnafu {
            message: "get_all_node_metrics",
        })?;

        Ok(rows
            .into_iter()
            .map(|r| {
                let node_id: String = r.get("node_id");
                let metrics = NodeMetrics {
                    available_memory_bytes: r.get::<u64, _>("available_memory_bytes"),
                    total_memory_bytes: r.get::<u64, _>("total_memory_bytes"),
                    appends_per_sec: r.get::<u32, _>("appends_per_sec"),
                    active_extent_count: r.get::<u32, _>("active_extent_count"),
                    bytes_written_per_sec: r.get::<u64, _>("bytes_written_per_sec"),
                };
                (node_id, metrics)
            })
            .collect())
    }

    /// Count active current-epoch Primary assignments per node address.
    ///
    /// Used by `Allocator::pick_nodes()` to balance Primary roles across healthy
    /// nodes immediately during burst stream creation (before periodic heartbeat
    /// metrics reflect newly created streams) and across hosts with asymmetric RAM.
    pub async fn get_primary_counts_by_addr(&self) -> Result<HashMap<String, u32>, StorageError> {
        let rows = sqlx::query(
            "SELECT r.node_addr, COUNT(*) AS primary_count \
             FROM stream_replica r \
             INNER JOIN stream s ON r.stream_id = s.stream_id AND r.epoch = s.epoch \
             WHERE r.role = 0 \
             GROUP BY r.node_addr",
        )
        .fetch_all(&self.pool)
        .await
        .context(DatabaseSnafu {
            message: "get_primary_counts_by_addr",
        })?;

        Ok(rows
            .into_iter()
            .map(|r| {
                let addr: String = r.get("node_addr");
                let count: i64 = r.get("primary_count");
                (addr, count.max(0) as u32)
            })
            .collect())
    }

    /// Check if any node at `addr` is currently `Alive` (`CARBON-013`).
    pub async fn is_node_alive_by_addr(&self, addr: &str) -> Result<bool, StorageError> {
        let row = sqlx::query("SELECT 1 FROM node WHERE addr = ? AND state = ? LIMIT 1")
            .bind(addr)
            .bind(NodeState::Alive.as_u8())
            .fetch_optional(&self.pool)
            .await
            .context(DatabaseSnafu {
                message: "is_node_alive_by_addr",
            })?;
        Ok(row.is_some())
    }

    /// Query sealed extents that have been stuck past the given threshold.
    /// Includes all S3-class streams (`replication_factor >= 1` — `CARBON-005`).
    pub async fn get_stale_sealed_extents(
        &self,
        threshold_secs: u64,
    ) -> Result<Vec<StaleExtentRow>, StorageError> {
        let rows = sqlx::query(
            "SELECT e.stream_id, e.extent_id, e.epoch, e.start_offset, e.end_offset \
             FROM extent e \
             JOIN stream s ON e.stream_id = s.stream_id \
             WHERE e.state = ? \
               AND e.start_offset < e.end_offset \
               AND e.sealed_at IS NOT NULL \
               AND e.sealed_at < NOW(3) - INTERVAL ? SECOND \
               AND s.storage_class = 0 \
               AND s.replication_factor >= 1 \
             ORDER BY e.sealed_at ASC",
        )
        .bind(ExtentState::Sealed.as_u8())
        .bind(threshold_secs as i64)
        .fetch_all(&self.pool)
        .await
        .context(DatabaseSnafu {
            message: "get_stale_sealed_extents",
        })?;

        Ok(rows
            .iter()
            .map(|row| StaleExtentRow {
                stream_id: StreamId(row.get::<u32, _>("stream_id")),
                extent_id: ExtentId(row.get::<i64, _>("extent_id") as u32),
                epoch: Epoch(row.get::<i32, _>("epoch") as u32),
                start_offset: row.get::<i64, _>("start_offset") as u64,
                end_offset: row.get::<i64, _>("end_offset") as u64,
            })
            .collect())
    }

    /// Map a sqlx Row to a NodeRow.
    fn map_node_row(r: sqlx::mysql::MySqlRow) -> NodeRow {
        let state_val = r.get::<i8, _>("state") as u8;
        let incarnation_id = r
            .try_get::<u64, _>("incarnation_id")
            .or_else(|_| r.try_get::<i64, _>("incarnation_id").map(|v| v as u64))
            .unwrap_or(0);
        let last_heartbeat_ms = r.try_get::<i64, _>("last_heartbeat_ms").unwrap_or(0);
        NodeRow {
            node_id: r.get("node_id"),
            addr: r.get("addr"),
            heartbeat_interval_ms: r.get("heartbeat_interval_ms"),
            state: NodeState::from_u8(state_val).unwrap_or(NodeState::Unspecified),
            availability_zone: r.get("availability_zone"),
            placement_group: r.get("placement_group"),
            incarnation_id,
            last_heartbeat_ms,
        }
    }

    // ── Epoch operations ──

    /// Get the current epoch for a stream.
    pub async fn get_stream_epoch(&self, stream_id: StreamId) -> Result<Epoch, StorageError> {
        let row = sqlx::query("SELECT epoch FROM stream WHERE stream_id = ?")
            .bind(stream_id.0)
            .fetch_one(&self.pool)
            .await
            .context(DatabaseSnafu {
                message: "get_stream_epoch",
            })?;
        Ok(Epoch(row.get::<i32, _>("epoch") as u32))
    }

    // ── Leadership lease operations ──

    /// Try to acquire the leadership lease. Returns true if acquired.
    ///
    /// Succeeds if the lease is expired or already held by this node.
    pub async fn try_acquire_leadership(
        &self,
        node_id: &str,
        lease_duration_secs: u32,
    ) -> Result<bool, StorageError> {
        let result = sqlx::query(
            "UPDATE stream_manager_leadership \
             SET node_id = ?, lease_until = DATE_ADD(NOW(3), INTERVAL ? SECOND) \
             WHERE id = 1 AND (lease_until < NOW(3) OR node_id = ?)",
        )
        .bind(node_id)
        .bind(lease_duration_secs)
        .bind(node_id)
        .execute(&self.pool)
        .await
        .context(DatabaseSnafu {
            message: "acquire_leadership",
        })?;

        Ok(result.rows_affected() > 0)
    }

    /// Renew the leadership lease. Returns true if renewed (caller still holds it).
    pub async fn renew_leadership(
        &self,
        node_id: &str,
        lease_duration_secs: u32,
    ) -> Result<bool, StorageError> {
        let result = sqlx::query(
            "UPDATE stream_manager_leadership \
             SET lease_until = DATE_ADD(NOW(3), INTERVAL ? SECOND) \
             WHERE id = 1 AND node_id = ?",
        )
        .bind(lease_duration_secs)
        .bind(node_id)
        .execute(&self.pool)
        .await
        .context(DatabaseSnafu {
            message: "renew_leadership",
        })?;

        Ok(result.rows_affected() > 0)
    }

    /// Release the leadership lease (graceful shutdown).
    pub async fn release_leadership(&self, node_id: &str) -> Result<(), StorageError> {
        sqlx::query(
            "UPDATE stream_manager_leadership \
             SET node_id = '', lease_until = '2000-01-01 00:00:00' \
             WHERE id = 1 AND node_id = ?",
        )
        .bind(node_id)
        .execute(&self.pool)
        .await
        .context(DatabaseSnafu {
            message: "release_leadership",
        })?;
        Ok(())
    }

    /// Return the current leader's node_id if the lease is still active.
    pub async fn get_leader(&self) -> Result<Option<String>, StorageError> {
        let row: Option<(String,)> = sqlx::query_as(
            "SELECT node_id FROM stream_manager_leadership \
             WHERE id = 1 AND node_id != '' AND lease_until >= NOW(3)",
        )
        .fetch_optional(&self.pool)
        .await
        .context(DatabaseSnafu {
            message: "get_leader",
        })?;
        Ok(row.map(|(id,)| id))
    }

    /// Record an extent sealed notification from a Primary EN (autonomous extent creation).
    ///
    /// Handles out-of-order notifications gracefully:
    /// 1. Insert the sealed extent if it doesn't exist yet (out-of-order case).
    /// 2. Seal it (idempotent — only updates Active extents).
    /// 3. Insert the new active extent (idempotent — INSERT IGNORE).
    /// 4. Fix start_offset of the new extent if it was inserted out-of-order
    ///    with a placeholder (start_offset=0 from a later notification).
    /// 5. Update stream_sequence.
    ///
    /// No replica manipulation needed — replicas are stored at (stream_id, epoch)
    /// level and all extents within an epoch inherit the same replica set.
    ///
    /// Safe against a racing `record_extent_flushed`: if the flushed notification
    /// arrived first and installed a row in state `Flushed`, the `INSERT IGNORE`
    /// Record an autonomous quorum-sealed extent and (optionally) its successor
    /// (`new_extent_id > 0`).
    ///
    /// Returns `Ok(true)` if `epoch` matches the stream's current active epoch,
    /// or `Ok(false)` if the stream has already moved to a newer epoch (stale).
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
        let mut conn = self.pool.acquire().await.context(DatabaseSnafu {
            message: "acquire connection",
        })?;
        let mut tx = conn.begin().await.context(DatabaseSnafu {
            message: "begin transaction",
        })?;

        // Validate epoch matches current stream epoch.
        let row = sqlx::query("SELECT epoch FROM stream WHERE stream_id = ? FOR UPDATE")
            .bind(stream_id.0)
            .fetch_optional(&mut *tx)
            .await
            .context(DatabaseSnafu {
                message: "lock stream",
            })?;

        if let Some(row) = row {
            let current_epoch = Epoch(row.get::<i32, _>("epoch") as u32);
            if epoch != current_epoch {
                // Stale notification from an old epoch — skip and inform EN.
                tx.commit()
                    .await
                    .context(DatabaseSnafu { message: "commit" })?;
                return Ok(false);
            }
        } else {
            return common::errors::UnknownStreamSnafu { stream_id }.fail();
        }

        let (eff_min_ts, eff_max_ts) = if end_offset > start_offset {
            (first_timestamp_ms, max_timestamp_ms)
        } else {
            (0, 0)
        };

        // Upsert the sealed extent with its explicit authoritative [start_offset, end_offset)
        // and [first_timestamp, max_timestamp]. Idempotent: never regresses Flushed -> Sealed.
        sqlx::query(
            "INSERT INTO extent (stream_id, extent_id, start_offset, end_offset, first_timestamp, max_timestamp, state, epoch, primary_ready, sealed_at) \
             VALUES (?, ?, ?, ?, ?, ?, ?, ?, 1, NOW(3)) \
             ON DUPLICATE KEY UPDATE \
               start_offset = VALUES(start_offset), \
               end_offset = IF(state = ?, end_offset, VALUES(end_offset)), \
               first_timestamp = IF(state = ? OR VALUES(end_offset) <= VALUES(start_offset), first_timestamp, VALUES(first_timestamp)), \
               max_timestamp = IF(state = ? OR VALUES(end_offset) <= VALUES(start_offset), max_timestamp, VALUES(max_timestamp)), \
               sealed_at = IFNULL(sealed_at, NOW(3)), \
               state = IF(state = ?, VALUES(state), state)",
        )
        .bind(stream_id.0)
        .bind(sealed_extent_id.0 as i64)
        .bind(start_offset as i64)
        .bind(end_offset as i64)
        .bind(eff_min_ts)
        .bind(eff_max_ts)
        .bind(ExtentState::Sealed.as_u8())
        .bind(epoch.0 as i32)
        .bind(ExtentState::Flushed.as_u8())
        .bind(ExtentState::Flushed.as_u8())
        .bind(ExtentState::Flushed.as_u8())
        .bind(ExtentState::Active.as_u8())
        .execute(&mut *tx)
        .await
        .context(DatabaseSnafu {
            message: "upsert sealed extent",
        })?;

        // Insert new active successor extent when provided (new_extent_id == 0 means SealedOnly).
        if new_extent_id.0 > 0 {
            sqlx::query(
                "INSERT IGNORE INTO extent (stream_id, extent_id, start_offset, end_offset, state, epoch, primary_ready) \
                 VALUES (?, ?, ?, ?, ?, ?, 1)",
            )
            .bind(stream_id.0)
            .bind(new_extent_id.0 as i64)
            .bind(end_offset as i64)
            .bind(end_offset as i64)
            .bind(ExtentState::Active.as_u8())
            .bind(epoch.0 as i32)
            .execute(&mut *tx)
            .await
            .context(DatabaseSnafu {
                message: "insert new extent",
            })?;

            sqlx::query(
                "UPDATE stream_sequence SET next_extent_id = GREATEST(next_extent_id, ?) WHERE stream_id = ?",
            )
            .bind((new_extent_id.0 + 1) as i64)
            .bind(stream_id.0)
            .execute(&mut *tx)
            .await
            .context(DatabaseSnafu {
                message: "update stream_sequence",
            })?;
        }

        if let Some(blob) = producer_state
            && !blob.is_empty()
        {
            sqlx::query("UPDATE stream SET producer_state = ? WHERE stream_id = ?")
                .bind(blob)
                .bind(stream_id.0)
                .execute(&mut *tx)
                .await
                .context(DatabaseSnafu {
                    message: "checkpoint stream producer_state on UpdateExtentSealed",
                })?;
        }

        tx.commit()
            .await
            .context(DatabaseSnafu { message: "commit" })?;

        Ok(true)
    }

    /// Atomically seal `expected_epoch` in place (`SealedOnly`: no epoch bump
    /// and no successor `Active` extent) for `IsolateMode::Panic` when fewer
    /// than `RF/2 + 1` Alive peers remain to allocate a replacement replica set.
    ///
    /// Reconciles any autonomous predecessor extents, seals `sealed_extent_id`
    /// with `commit_pending = 1` (clamping against any already-`Flushed` S3
    /// extent or `trim_offset`), and marks 0-record sealed extents `Flushed`.
    /// Returns `Ok(None)` if `stream.epoch` already advanced past `expected_epoch`.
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
        producer_state: &common::producer_state::ProducerStateUpdate,
    ) -> Result<Option<(ExtentId, u64)>, StorageError> {
        let mut conn = self.pool.acquire().await.context(DatabaseSnafu {
            message: "seal_epoch_only acquire connection",
        })?;
        let mut tx = conn.begin().await.context(DatabaseSnafu {
            message: "seal_epoch_only begin transaction",
        })?;

        let stream_row =
            sqlx::query("SELECT epoch, trim_offset FROM stream WHERE stream_id = ? FOR UPDATE")
                .bind(stream_id.0)
                .fetch_optional(&mut *tx)
                .await
                .context(DatabaseSnafu {
                    message: "seal_epoch_only lock stream",
                })?;
        let Some(stream_row) = stream_row else {
            return common::errors::UnknownStreamSnafu { stream_id }.fail();
        };
        let current_epoch = Epoch(stream_row.get::<i32, _>("epoch") as u32);
        if current_epoch != expected_epoch {
            tx.commit().await.context(DatabaseSnafu {
                message: "seal_epoch_only commit stale",
            })?;
            return Ok(None);
        }
        let trim_offset = stream_row.get::<u64, _>("trim_offset");

        let (effective_sealed_eid, effective_end_offset, _max_reconciled_eid) =
            Self::seal_epoch_extents_tx(
                &mut tx,
                stream_id,
                expected_epoch,
                trim_offset,
                sealed_extent_id,
                end_offset,
                first_timestamp_ms,
                max_timestamp_ms,
                reconciled_extents,
            )
            .await?;

        if let common::producer_state::ProducerStateUpdate::Replace(opt_blob) = producer_state {
            let truncated = match opt_blob.as_deref() {
                Some(blob) if !blob.is_empty() => {
                    common::producer_state::truncate_producer_state_blob(blob, effective_end_offset)
                        .map_err(|e| {
                            InternalSnafu {
                                message: format!(
                                    "corrupt producer_state during seal_epoch_only for stream {stream_id}: {e}"
                                ),
                            }
                            .build()
                        })?
                }
                _ => None,
            };
            sqlx::query("UPDATE stream SET producer_state = ? WHERE stream_id = ?")
                .bind(truncated.as_deref())
                .bind(stream_id.0)
                .execute(&mut *tx)
                .await
                .context(DatabaseSnafu {
                    message: "update stream producer_state on seal_epoch_only",
                })?;
        }

        tx.commit().await.context(DatabaseSnafu {
            message: "seal_epoch_only commit",
        })?;
        Ok(Some((effective_sealed_eid, effective_end_offset)))
    }

    /// Shared transactional extent-sealing core used by both
    /// `bump_epoch_and_seal_allocate_inner` and `seal_epoch_only`:
    /// - Enforces `prior_epoch_floor`, `trim_offset`, and `flushed_floor`
    ///   (advancing `effective_sealed_eid` whenever an already-`Flushed` extent
    ///   exceeds `clamped_end` — `CARBON-001`).
    /// - Reconciles autonomous predecessors at or before `effective_sealed_eid`.
    /// - Prunes superseded non-`Flushed` extents beyond `effective_sealed_eid` /
    ///   `effective_end_offset` (Step 3a).
    /// - Seals target & remaining extents, marks `commit_pending = 1`, and marks
    ///   0-record sealed extents `Flushed` (Steps 3b–3d).
    #[allow(clippy::too_many_arguments)]
    async fn seal_epoch_extents_tx(
        tx: &mut sqlx::Transaction<'_, sqlx::MySql>,
        stream_id: StreamId,
        expected_epoch: Epoch,
        trim_offset: u64,
        extent_id: ExtentId,
        end_offset: u64,
        first_timestamp_ms: u64,
        max_timestamp_ms: u64,
        reconciled_extents: &[(ExtentId, u64, u64, ExtentState, u64, u64)],
    ) -> Result<(ExtentId, u64, u32), StorageError> {
        // Step 2a: Ensure the sealed end_offset never regresses below any prior
        // epoch's recorded `end_offset` OR any already-Flushed durable S3 extent
        // in `expected_epoch` (`CARBON-001`).
        let prior_epoch_floor: u64 = sqlx::query(
            "SELECT MAX(end_offset) AS max_end FROM extent \
             WHERE stream_id = ? AND epoch < ?",
        )
        .bind(stream_id.0)
        .bind(expected_epoch.0 as i32)
        .fetch_one(&mut **tx)
        .await
        .context(DatabaseSnafu {
            message: "query prior epoch floor inside epoch seal tx",
        })?
        .try_get::<Option<i64>, _>("max_end")
        .ok()
        .flatten()
        .unwrap_or(0)
        .max(0) as u64;

        let flushed_floor = sqlx::query(
            "SELECT extent_id, end_offset FROM extent \
             WHERE stream_id = ? AND epoch = ? AND state = ? AND end_offset > start_offset \
             ORDER BY end_offset DESC, extent_id DESC LIMIT 1",
        )
        .bind(stream_id.0)
        .bind(expected_epoch.0 as i32)
        .bind(ExtentState::Flushed.as_u8())
        .fetch_optional(&mut **tx)
        .await
        .context(DatabaseSnafu {
            message: "query flushed floor inside epoch seal tx",
        })?;

        let existing_max_eid: u32 = sqlx::query(
            "SELECT COALESCE(MAX(extent_id), 0) AS max_eid FROM extent WHERE stream_id = ?",
        )
        .bind(stream_id.0)
        .fetch_one(&mut **tx)
        .await
        .context(DatabaseSnafu {
            message: "query max extent_id inside epoch seal tx",
        })?
        .try_get::<i64, _>("max_eid")
        .unwrap_or(0)
        .max(0) as u32;

        let clamped_end = end_offset.max(prior_epoch_floor).max(trim_offset);
        let max_flushed_end = flushed_floor
            .as_ref()
            .map(|row| row.get::<i64, _>("end_offset").max(0) as u64)
            .unwrap_or(0);
        let (effective_sealed_eid, effective_end_offset) = match flushed_floor {
            Some(row) => {
                let flushed_eid = ExtentId(row.get::<i64, _>("extent_id") as u32);
                let flushed_end = row.get::<i64, _>("end_offset").max(0) as u64;
                if flushed_end > clamped_end {
                    log::warn!(
                        "seal_epoch_extents_tx: clamping stream {} epoch {} seal end_offset {} up to Flushed extent {} end_offset {}",
                        stream_id,
                        expected_epoch,
                        clamped_end,
                        flushed_eid,
                        flushed_end
                    );
                    (ExtentId(flushed_eid.0.max(extent_id.0)), flushed_end)
                } else {
                    (extent_id, clamped_end)
                }
            }
            None => (extent_id, clamped_end),
        };

        // ISO-4: If `effective_sealed_eid` itself is already `Flushed` in
        // `expected_epoch`, its S3 object and `[start_offset, end_offset)` are
        // immutable (Step 3b only updates `Active`/`Sealed` rows). Never advance
        // `effective_end_offset` past an already-Flushed tail extent (e.g., when
        // a Primary's shutdown `SealedOnly` upload at quorum-committed `X`
        // commits before a Secondary fallback seal resolves unacked `Y > X`),
        // which would leave a permanent `[X, Y)` offset hole before `Epoch(E+1)`.
        let target_flushed_end: Option<u64> = sqlx::query(
            "SELECT end_offset FROM extent \
             WHERE stream_id = ? AND epoch = ? AND extent_id = ? AND state = ?",
        )
        .bind(stream_id.0)
        .bind(expected_epoch.0 as i32)
        .bind(effective_sealed_eid.0 as i64)
        .bind(ExtentState::Flushed.as_u8())
        .fetch_optional(&mut **tx)
        .await
        .context(DatabaseSnafu {
            message: "query target flushed end inside epoch seal tx",
        })?
        .map(|r| r.get::<i64, _>("end_offset").max(0) as u64);

        let effective_end_offset = match target_flushed_end {
            Some(flushed_end) if effective_end_offset > flushed_end => {
                let capped = flushed_end
                    .max(max_flushed_end)
                    .max(prior_epoch_floor)
                    .max(trim_offset);
                log::warn!(
                    "seal_epoch_extents_tx: clamping stream {} epoch {} seal end_offset {} down to immutable Flushed extent {} end_offset {}",
                    stream_id,
                    expected_epoch,
                    effective_end_offset,
                    effective_sealed_eid,
                    capped
                );
                capped
            }
            _ => effective_end_offset,
        };
        let clamped_end = clamped_end.min(effective_end_offset);

        // Step 2b: Atomically reconcile any autonomous predecessor/sealed extents
        // from `expected_epoch` at or before `effective_sealed_eid` inside the same
        // transaction so DB errors abort the seal without bumping `stream.epoch` (ISSUE3-002).
        let mut max_reconciled_eid = effective_sealed_eid.0.max(existing_max_eid);
        for (rec_eid, rec_start, rec_end, _rec_state, rec_min_ts, rec_max_ts) in reconciled_extents
        {
            if rec_eid.0 > effective_sealed_eid.0 {
                continue;
            }
            if *rec_eid != effective_sealed_eid && *rec_start >= effective_end_offset {
                continue;
            }
            if rec_eid.0 > max_reconciled_eid {
                max_reconciled_eid = rec_eid.0;
            }
            let clamped_rec_end = if *rec_eid == effective_sealed_eid {
                effective_end_offset
            } else {
                (*rec_end).min(effective_end_offset)
            };
            Self::upsert_reconciled_extent_tx(
                tx,
                stream_id,
                expected_epoch,
                *rec_eid,
                *rec_start,
                clamped_rec_end,
                *rec_min_ts,
                *rec_max_ts,
                "reconcile extent inside epoch seal tx",
            )
            .await?;
        }

        // Step 3a: Prune any non-Flushed phantom/superseded extents in
        // `expected_epoch` beyond `effective_sealed_eid` or starting above the
        // resolved `effective_end_offset` (`CARBON-001`).
        sqlx::query(
            "DELETE FROM extent \
             WHERE stream_id = ? AND epoch = ? AND state != ? \
               AND ( \
                 extent_id > ? \
                 OR start_offset > ? \
                 OR (extent_id != ? AND start_offset = ?) \
               )",
        )
        .bind(stream_id.0)
        .bind(expected_epoch.0 as i32)
        .bind(ExtentState::Flushed.as_u8())
        .bind(effective_sealed_eid.0 as i64)
        .bind(effective_end_offset as i64)
        .bind(effective_sealed_eid.0 as i64)
        .bind(effective_end_offset as i64)
        .execute(&mut **tx)
        .await
        .context(DatabaseSnafu {
            message: "prune superseded non-flushed extents in sealed epoch",
        })?;

        // Step 3b: Seal the resolved target extent (`extent_id`) at `clamped_end`
        // and mark `commit_pending = 1` on `effective_sealed_eid` (even if already
        // Flushed) so Phase 2 `SealExtentNodeCommit` is durably retried until every
        // live old replica fences the epoch and prunes superseded extents.
        sqlx::query(
            "UPDATE extent \
             SET state = ?, \
                 end_offset = GREATEST(start_offset, ?), \
                 first_timestamp = IF(GREATEST(start_offset, ?) > start_offset, ?, first_timestamp), \
                 max_timestamp = IF(GREATEST(start_offset, ?) > start_offset, ?, max_timestamp), \
                 sealed_at = IFNULL(sealed_at, NOW(3)) \
             WHERE stream_id = ? AND extent_id = ? AND state IN (?, ?)",
        )
        .bind(ExtentState::Sealed.as_u8())
        .bind(clamped_end as i64)
        .bind(clamped_end as i64)
        .bind(first_timestamp_ms)
        .bind(clamped_end as i64)
        .bind(max_timestamp_ms)
        .bind(stream_id.0)
        .bind(extent_id.0 as i64)
        .bind(ExtentState::Active.as_u8())
        .bind(ExtentState::Sealed.as_u8())
        .execute(&mut **tx)
        .await
        .context(DatabaseSnafu {
            message: "seal target extent",
        })?;

        sqlx::query("UPDATE extent SET commit_pending = 1 WHERE stream_id = ? AND extent_id = ?")
            .bind(stream_id.0)
            .bind(effective_sealed_eid.0 as i64)
            .execute(&mut **tx)
            .await
            .context(DatabaseSnafu {
                message: "mark commit_pending on effective sealed extent",
            })?;

        // Step 3c: Seal any remaining Active extents in `expected_epoch` and clamp
        // all non-Flushed extents in `expected_epoch` to `<= effective_end_offset`
        // so extent ranges are strictly disjoint and monotonic (`CARBON-001`).
        sqlx::query(
            "UPDATE extent \
             SET state = ?, \
                 end_offset = GREATEST(start_offset, LEAST(end_offset, ?)), \
                 sealed_at = IFNULL(sealed_at, NOW(3)) \
             WHERE stream_id = ? AND epoch = ? AND state IN (?, ?)",
        )
        .bind(ExtentState::Sealed.as_u8())
        .bind(effective_end_offset as i64)
        .bind(stream_id.0)
        .bind(expected_epoch.0 as i32)
        .bind(ExtentState::Active.as_u8())
        .bind(ExtentState::Sealed.as_u8())
        .execute(&mut **tx)
        .await
        .context(DatabaseSnafu {
            message: "seal and clamp remaining extents at old epoch",
        })?;

        // Step 3d: Empty (0-record) sealed extents have nothing to upload to S3;
        // mark them Flushed directly (s3_key = NULL) so the stale-flush DR scanner
        // never retries them indefinitely (#13).
        sqlx::query(
            "UPDATE extent SET state = ?, flushed_at = IFNULL(flushed_at, NOW(3)) \
             WHERE stream_id = ? AND epoch = ? AND state = ? AND start_offset = end_offset",
        )
        .bind(ExtentState::Flushed.as_u8())
        .bind(stream_id.0)
        .bind(expected_epoch.0 as i32)
        .bind(ExtentState::Sealed.as_u8())
        .execute(&mut **tx)
        .await
        .context(DatabaseSnafu {
            message: "mark empty sealed extents flushed",
        })?;

        Ok((
            effective_sealed_eid,
            effective_end_offset,
            max_reconciled_eid,
        ))
    }

    /// Record a progress update for an active extent (periodic observability report).
    ///
    /// Updates end_offset for the extent if the reported offset is larger than
    /// the current value. Only updates Active extents. Idempotent and epoch-validated.
    /// Update periodic write progress for an active extent (observability).
    ///
    /// Executed as a single lock-free monotonic `UPDATE` filtered by `(stream_id,
    /// extent_id, epoch, state = Active)` — avoiding `SELECT ... FROM stream FOR UPDATE`
    /// lock contention every 5s across active streams (#11).
    pub async fn record_extent_progress(
        &self,
        stream_id: StreamId,
        epoch: Epoch,
        extent_id: ExtentId,
        current_offset: u64,
    ) -> Result<(), StorageError> {
        sqlx::query(
            "UPDATE extent SET end_offset = ? \
             WHERE stream_id = ? AND extent_id = ? AND epoch = ? AND state = ? AND end_offset < ?",
        )
        .bind(current_offset as i64)
        .bind(stream_id.0)
        .bind(extent_id.0 as i64)
        .bind(epoch.0 as i32)
        .bind(ExtentState::Active.as_u8())
        .bind(current_offset as i64)
        .execute(&self.pool)
        .await
        .context(DatabaseSnafu {
            message: "update extent progress",
        })?;
        Ok(())
    }

    /// Apply a batch of active extent progress updates in chunked primary-key
    /// `CASE` `UPDATE` statements (`CARBON-006`), amortizing `N` MySQL round-trips
    /// down to `ceil(N / 256)` without locking `stream` rows.
    pub async fn record_extent_progress_batch(
        &self,
        entries: &[ExtentProgressEntry],
    ) -> Result<(), StorageError> {
        const BATCH_CHUNK_SIZE: usize = 256;
        if entries.is_empty() {
            return Ok(());
        }
        let active_state = ExtentState::Active.as_u8();
        for chunk in entries.chunks(BATCH_CHUNK_SIZE) {
            if chunk.len() == 1 {
                let e = &chunk[0];
                self.record_extent_progress(e.stream_id, e.epoch, e.extent_id, e.current_offset.0)
                    .await?;
                continue;
            }
            let mut qb =
                sqlx::QueryBuilder::<sqlx::MySql>::new("UPDATE extent SET end_offset = CASE ");
            for e in chunk {
                let off = e.current_offset.0 as i64;
                qb.push("WHEN stream_id = ")
                    .push_bind(e.stream_id.0)
                    .push(" AND extent_id = ")
                    .push_bind(e.extent_id.0 as i64)
                    .push(" AND epoch = ")
                    .push_bind(e.epoch.0 as i32)
                    .push(" AND state = ")
                    .push_bind(active_state)
                    .push(" AND end_offset < ")
                    .push_bind(off)
                    .push(" THEN ")
                    .push_bind(off)
                    .push(" ");
            }
            qb.push("ELSE end_offset END WHERE state = ")
                .push_bind(active_state)
                .push(" AND (stream_id, extent_id) IN (");
            for (idx, e) in chunk.iter().enumerate() {
                if idx > 0 {
                    qb.push(", ");
                }
                qb.push("(")
                    .push_bind(e.stream_id.0)
                    .push(", ")
                    .push_bind(e.extent_id.0 as i64)
                    .push(")");
            }
            qb.push(")");
            qb.build()
                .execute(&self.pool)
                .await
                .context(DatabaseSnafu {
                    message: "record_extent_progress_batch",
                })?;
        }
        Ok(())
    }

    /// Record that an extent was flushed to S3 (EN confirms upload via UpdateExtentFlushed).
    ///
    /// Terminal state is always `Flushed` and this is an upsert: the extent row may
    /// not yet exist when this notification arrives, because the preceding
    /// `UpdateExtentSealed` is an independent fire-and-forget frame that may be
    /// reordered, dropped on a full channel, or lost across an SM reconnect/failover.
    /// The handler therefore accepts any starting row state:
    ///
    /// - **row missing**  → `INSERT` a fresh row directly in state `Flushed` with the
    ///   offsets from the notification. A later `record_extent_sealed` for the same
    ///   extent is a no-op (its `INSERT IGNORE` finds the row; its
    ///   `UPDATE ... WHERE state = Active` matches zero rows).
    /// - **`Active`**    → `UPDATE` to `Flushed`, set `end_offset` (may have been a
    ///   stale placeholder) and backfill `sealed_at`.
    /// - **`Sealed`**    → `UPDATE` to `Flushed` (the normal, in-order path).
    /// - **`Flushed`**   → idempotent no-op.
    ///
    /// Epoch semantics: the reported epoch is the **per-extent creation epoch**
    /// (immutable after allocation), NOT the stream's current epoch — which may be
    /// higher after an SM-driven seal/failover bumped it. We validate the reported
    /// epoch against the *extent row's* stored epoch only (after the seeding
    /// INSERT IGNORE + re-read). A mismatch is a stale/bogus notification and is
    /// skipped.
    /// Record that an extent was flushed to S3, storing `s3_key` (or a default
    /// canonical key when `None`) and `flushed_at` alongside the state transition.
    ///
    /// Returns `Ok(true)` **only** when the extent is authoritatively in
    /// `ExtentState::Flushed` for `epoch` at `end_offset >= db_end_offset`.
    /// Returns `Ok(false)` when a truncated or wrong-epoch flush was rejected so
    /// the caller does NOT broadcast `ForwardFlushed` and evict unflushed RAM (#5).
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
        let s3_key = match s3_key.filter(|k| !k.is_empty()) {
            Some(k) => k,
            None => {
                owned_default = format!("data/{}/{}_{}.dat", stream_id.0, start_offset, end_offset);
                &owned_default
            }
        };
        let mut conn = self.pool.acquire().await.context(DatabaseSnafu {
            message: "acquire connection",
        })?;
        let mut tx = conn.begin().await.context(DatabaseSnafu {
            message: "begin transaction",
        })?;

        // Lock stream row to serialize against concurrent epoch seals.
        let stream_row = sqlx::query("SELECT epoch FROM stream WHERE stream_id = ? FOR UPDATE")
            .bind(stream_id.0)
            .fetch_optional(&mut *tx)
            .await
            .context(DatabaseSnafu {
                message: "lock stream",
            })?;

        if stream_row.is_none() {
            return common::errors::UnknownStreamSnafu { stream_id }.fail();
        }

        // Causal invariant (Pillar 3): an extent MUST already exist in state
        // `Sealed` (or `Flushed` on idempotent retry) before `UpdateExtentFlushed`
        // can arrive. Missing rows and `Active` rows are rejected cleanly.
        let existing_row = sqlx::query(
            "SELECT epoch, state, start_offset, end_offset FROM extent \
             WHERE stream_id = ? AND extent_id = ? FOR UPDATE",
        )
        .bind(stream_id.0)
        .bind(extent_id.0 as i64)
        .fetch_optional(&mut *tx)
        .await
        .context(DatabaseSnafu {
            message: "lock extent",
        })?;

        let Some(row) = existing_row else {
            log::warn!(
                "record_extent_flushed: missing extent {} for stream {} (epoch={}) — rejecting",
                extent_id,
                stream_id,
                epoch.0,
            );
            tx.commit()
                .await
                .context(DatabaseSnafu { message: "commit" })?;
            return Ok(false);
        };

        let extent_epoch = Epoch(row.get::<i32, _>("epoch") as u32);
        let state_raw = row.get::<i8, _>("state") as u8;
        let db_start_offset = row.get::<i64, _>("start_offset").max(0) as u64;
        let db_end_offset = row.get::<i64, _>("end_offset").max(0) as u64;
        let extent_state = ExtentState::from_u8(state_raw).unwrap_or(ExtentState::Unspecified);

        if epoch != extent_epoch || start_offset != db_start_offset || end_offset != db_end_offset {
            log::warn!(
                "record_extent_flushed: mismatch for stream {} extent {}: \
                 reported (epoch={}, [{}, {})) != DB (epoch={}, [{}, {}), state={:?}) — rejecting",
                stream_id,
                extent_id,
                epoch.0,
                start_offset,
                end_offset,
                extent_epoch.0,
                db_start_offset,
                db_end_offset,
                extent_state,
            );
            tx.commit()
                .await
                .context(DatabaseSnafu { message: "commit" })?;
            return Ok(false);
        }

        let is_non_empty = end_offset > start_offset;
        let committed_flushed = match extent_state {
            ExtentState::Sealed => {
                sqlx::query(
                    "UPDATE extent SET state = ?, s3_key = ?, flushed_at = NOW(3), \
                        first_timestamp = IF(?, ?, first_timestamp), \
                        max_timestamp = IF(?, ?, max_timestamp) \
                     WHERE stream_id = ? AND extent_id = ? AND state = ?",
                )
                .bind(ExtentState::Flushed.as_u8())
                .bind(s3_key)
                .bind(is_non_empty)
                .bind(first_timestamp_ms)
                .bind(is_non_empty)
                .bind(max_timestamp_ms)
                .bind(stream_id.0)
                .bind(extent_id.0 as i64)
                .bind(ExtentState::Sealed.as_u8())
                .execute(&mut *tx)
                .await
                .context(DatabaseSnafu {
                    message: "update extent flushed (from Sealed)",
                })?;
                log::info!(
                    "record_extent_flushed: stream {} extent {} Sealed→Flushed (epoch={}, s3_key={})",
                    stream_id,
                    extent_id,
                    epoch.0,
                    s3_key,
                );
                true
            }
            ExtentState::Flushed => {
                sqlx::query(
                    "UPDATE extent SET s3_key = IFNULL(s3_key, ?), flushed_at = IFNULL(flushed_at, NOW(3)), \
                        first_timestamp = IF(?, ?, first_timestamp), \
                        max_timestamp = IF(?, ?, max_timestamp) \
                     WHERE stream_id = ? AND extent_id = ? AND state = ?",
                )
                .bind(s3_key)
                .bind(is_non_empty)
                .bind(first_timestamp_ms)
                .bind(is_non_empty)
                .bind(max_timestamp_ms)
                .bind(stream_id.0)
                .bind(extent_id.0 as i64)
                .bind(ExtentState::Flushed.as_u8())
                .execute(&mut *tx)
                .await
                .context(DatabaseSnafu {
                    message: "backfill flushed extent metadata",
                })?;
                log::debug!(
                    "record_extent_flushed: stream {} extent {} already Flushed (epoch={}), idempotent",
                    stream_id,
                    extent_id,
                    epoch.0,
                );
                true
            }
            ExtentState::Active | ExtentState::Unspecified => {
                log::warn!(
                    "record_extent_flushed: stream {} extent {} is in state {:?} (expected Sealed/Flushed, epoch={}) — rejecting",
                    stream_id,
                    extent_id,
                    extent_state,
                    epoch.0,
                );
                false
            }
        };

        tx.commit()
            .await
            .context(DatabaseSnafu { message: "commit" })?;

        Ok(committed_flushed)
    }

    /// Reconcile extents reported by a surviving EN during crash recovery.
    ///
    /// For each extent in the report, insert it if missing and update stream_sequence.
    /// Extents that are reported as sealed get their end_offset set.
    pub async fn reconcile_extents(
        &self,
        stream_id: StreamId,
        epoch: Epoch,
        extents: &[(ExtentId, u64, u64, ExtentState)], // (extent_id, start_offset, end_offset, state)
    ) -> Result<(), StorageError> {
        let mut conn = self.pool.acquire().await.context(DatabaseSnafu {
            message: "acquire connection",
        })?;
        let mut tx = conn.begin().await.context(DatabaseSnafu {
            message: "begin transaction",
        })?;

        // Fence against concurrent epoch bumps (`CARBON-001`): never insert
        // reported extents for a superseded epoch after `stream.epoch` advanced.
        let stream_row = sqlx::query("SELECT epoch FROM stream WHERE stream_id = ? FOR UPDATE")
            .bind(stream_id.0)
            .fetch_optional(&mut *tx)
            .await
            .context(DatabaseSnafu {
                message: "lock stream for reconcile_extents",
            })?;
        let Some(stream_row) = stream_row else {
            tx.commit()
                .await
                .context(DatabaseSnafu { message: "commit" })?;
            return Ok(());
        };
        let current_epoch = Epoch(stream_row.get::<i32, _>("epoch") as u32);
        if current_epoch != epoch {
            tx.commit()
                .await
                .context(DatabaseSnafu { message: "commit" })?;
            return Ok(());
        }

        let mut max_extent_id: u32 = 0;

        for (extent_id, start_offset, end_offset, state) in extents {
            if extent_id.0 > max_extent_id {
                max_extent_id = extent_id.0;
            }

            let db_state = if *state == ExtentState::Active {
                ExtentState::Active
            } else {
                ExtentState::Sealed
            };

            // Insert if not exists (populating sealed_at when already Sealed);
            // on duplicate key, evaluate end_offset and sealed_at BEFORE updating
            // `state` because MySQL evaluates ON DUPLICATE KEY UPDATE assignments
            // left-to-right and later expressions observe the updated column value.
            sqlx::query(
                "INSERT INTO extent (stream_id, extent_id, start_offset, end_offset, state, epoch, sealed_at) \
                 VALUES (?, ?, ?, ?, ?, ?, IF(? = 2, NOW(3), NULL)) \
                 ON DUPLICATE KEY UPDATE \
                   start_offset = IF(start_offset = 0 AND VALUES(start_offset) > 0, VALUES(start_offset), start_offset), \
                   end_offset = IF(state = 1 AND VALUES(state) = 2, VALUES(end_offset), end_offset), \
                   sealed_at = IF( \
                       (state = 1 AND VALUES(state) = 2) OR (VALUES(state) = 2 AND sealed_at IS NULL), \
                       NOW(3), \
                       sealed_at \
                   ), \
                   state = IF(state = 1 AND VALUES(state) = 2, VALUES(state), state)",
            )
            .bind(stream_id.0)
            .bind(extent_id.0 as i64)
            .bind(*start_offset as i64)
            .bind(*end_offset as i64)
            .bind(db_state.as_u8())
            .bind(epoch.0 as i32)
            .bind(db_state.as_u8())
            .execute(&mut *tx)
            .await
            .context(DatabaseSnafu { message: "reconcile extent" })?;
        }

        // Update stream_sequence to be at least max_extent_id + 1.
        if max_extent_id > 0 {
            sqlx::query(
                "UPDATE stream_sequence SET next_extent_id = GREATEST(next_extent_id, ?) WHERE stream_id = ?",
            )
            .bind((max_extent_id + 1) as i64)
            .bind(stream_id.0)
            .execute(&mut *tx)
            .await
            .context(DatabaseSnafu { message: "update stream_sequence" })?;
        }

        tx.commit()
            .await
            .context(DatabaseSnafu { message: "commit" })?;

        Ok(())
    }

    // ── Metadata retention GC & observability (`CARBON-015`) ──

    /// Prune expired historical metadata rows (`extent` and orphaned `stream_replica`)
    /// older than `retention_secs`, enforcing a **strict contiguous prefix trim** per
    /// stream (`CARBON-015`):
    ///
    /// - Eligible rows:
    ///   - Any `Flushed` extent with `flushed_at < NOW(3) - INTERVAL retention_secs SECOND`
    ///   - For `StorageClass::Memory` streams, also any `Sealed` extent with
    ///     `sealed_at < NOW(3) - INTERVAL retention_secs SECOND`
    /// - Never deletes a stream's latest (`MAX(extent_id)`) extent, even under `SealedOnly`
    ///   backpressure, so every stream keeps an anchor extent.
    /// - Stops at the first non-eligible extent in `extent_id ASC` order so retention GC
    ///   never creates offset holes if a newer extent flushed ahead of an older one.
    /// - Advances `stream.trim_offset` atomically and deletes orphaned `stream_replica` rows
    ///   whose `epoch < stream.epoch` and no remaining extent references.
    pub async fn prune_expired_metadata(
        &self,
        retention_secs: u64,
        batch_size: u32,
    ) -> Result<MetadataGcStats, StorageError> {
        if retention_secs == 0 || batch_size == 0 {
            return Ok(MetadataGcStats::default());
        }

        let retention_i64 = retention_secs.min(i64::MAX as u64) as i64;
        let candidate_rows = sqlx::query(
            "SELECT DISTINCT e.stream_id \
             FROM extent e \
             INNER JOIN stream s ON e.stream_id = s.stream_id \
             WHERE (e.state = ? AND e.flushed_at IS NOT NULL AND e.flushed_at < NOW(3) - INTERVAL ? SECOND) \
                OR (s.storage_class = ? AND e.state = ? AND e.sealed_at IS NOT NULL AND e.sealed_at < NOW(3) - INTERVAL ? SECOND) \
             LIMIT 64",
        )
        .bind(ExtentState::Flushed.as_u8())
        .bind(retention_i64)
        .bind(StorageClass::Memory.as_u8())
        .bind(ExtentState::Sealed.as_u8())
        .bind(retention_i64)
        .fetch_all(&self.pool)
        .await
        .context(DatabaseSnafu {
            message: "prune_expired_metadata (find candidate streams)",
        })?;

        if candidate_rows.is_empty() {
            return Ok(MetadataGcStats::default());
        }

        let mut stats = MetadataGcStats::default();
        let mut remaining_budget = batch_size as u64;

        for row in candidate_rows {
            if remaining_budget == 0 {
                break;
            }
            let stream_id = StreamId(row.get::<u32, _>("stream_id"));

            let mut conn = self.pool.acquire().await.context(DatabaseSnafu {
                message: "prune_expired_metadata (acquire)",
            })?;
            let mut tx = conn.begin().await.context(DatabaseSnafu {
                message: "prune_expired_metadata (begin tx)",
            })?;

            let stream_row = sqlx::query(
                "SELECT epoch, trim_offset, storage_class FROM stream WHERE stream_id = ? FOR UPDATE",
            )
            .bind(stream_id.0)
            .fetch_optional(&mut *tx)
            .await
            .context(DatabaseSnafu {
                message: "prune_expired_metadata (lock stream)",
            })?;
            let Some(stream_row) = stream_row else {
                tx.commit().await.context(DatabaseSnafu {
                    message: "prune_expired_metadata (commit empty)",
                })?;
                continue;
            };

            let current_epoch = stream_row.get::<i32, _>("epoch");
            let current_trim = stream_row.get::<u64, _>("trim_offset");
            let storage_class = StorageClass::from_u8(stream_row.get::<u8, _>("storage_class"))
                .unwrap_or(StorageClass::S3);

            let max_eid: u32 = sqlx::query(
                "SELECT COALESCE(MAX(extent_id), 0) AS max_eid FROM extent WHERE stream_id = ?",
            )
            .bind(stream_id.0)
            .fetch_one(&mut *tx)
            .await
            .context(DatabaseSnafu {
                message: "prune_expired_metadata (max extent_id)",
            })?
            .try_get::<i64, _>("max_eid")
            .unwrap_or(0)
            .max(0) as u32;

            if max_eid == 0 {
                tx.commit().await.context(DatabaseSnafu {
                    message: "prune_expired_metadata (commit no extents)",
                })?;
                continue;
            }

            let prefix_rows = sqlx::query(
                "SELECT extent_id, end_offset, state, \
                        IF(flushed_at IS NOT NULL AND flushed_at < NOW(3) - INTERVAL ? SECOND, 1, 0) AS flushed_expired, \
                        IF(sealed_at IS NOT NULL AND sealed_at < NOW(3) - INTERVAL ? SECOND, 1, 0) AS sealed_expired \
                 FROM extent \
                 WHERE stream_id = ? \
                 ORDER BY extent_id ASC \
                 LIMIT ?",
            )
            .bind(retention_i64)
            .bind(retention_i64)
            .bind(stream_id.0)
            .bind(remaining_budget as i64)
            .fetch_all(&mut *tx)
            .await
            .context(DatabaseSnafu {
                message: "prune_expired_metadata (scan prefix)",
            })?;

            let mut max_pruned_eid: Option<u32> = None;
            let mut new_trim_offset = current_trim;
            let mut pruned_for_stream = 0u64;

            for ext_row in prefix_rows {
                let eid = ext_row.get::<i32, _>("extent_id") as u32;
                if eid >= max_eid {
                    // Always retain at least the stream's latest extent as an anchor.
                    break;
                }
                let state = ExtentState::from_u8(ext_row.get::<i8, _>("state") as u8)
                    .unwrap_or(ExtentState::Active);
                let flushed_expired = ext_row.get::<i64, _>("flushed_expired") != 0;
                let sealed_expired = ext_row.get::<i64, _>("sealed_expired") != 0;

                let eligible = (state == ExtentState::Flushed && flushed_expired)
                    || (storage_class == StorageClass::Memory
                        && state == ExtentState::Sealed
                        && sealed_expired);
                if !eligible {
                    // Strict contiguous prefix: stop at the first non-expired or unflushed extent.
                    break;
                }

                let end_offset = ext_row.get::<i64, _>("end_offset").max(0) as u64;
                max_pruned_eid = Some(eid);
                new_trim_offset = new_trim_offset.max(end_offset);
                pruned_for_stream += 1;
            }

            if let Some(cutoff_eid) = max_pruned_eid {
                let del_ext =
                    sqlx::query("DELETE FROM extent WHERE stream_id = ? AND extent_id <= ?")
                        .bind(stream_id.0)
                        .bind(cutoff_eid as i64)
                        .execute(&mut *tx)
                        .await
                        .context(DatabaseSnafu {
                            message: "prune_expired_metadata (delete extents)",
                        })?;

                sqlx::query(
                    "UPDATE stream SET trim_offset = GREATEST(trim_offset, ?) WHERE stream_id = ?",
                )
                .bind(new_trim_offset)
                .bind(stream_id.0)
                .execute(&mut *tx)
                .await
                .context(DatabaseSnafu {
                    message: "prune_expired_metadata (advance trim_offset)",
                })?;

                let del_rep = sqlx::query(
                    "DELETE r FROM stream_replica r \
                     WHERE r.stream_id = ? AND r.epoch < ? \
                       AND NOT EXISTS ( \
                           SELECT 1 FROM extent e \
                           WHERE e.stream_id = r.stream_id AND e.epoch = r.epoch \
                       )",
                )
                .bind(stream_id.0)
                .bind(current_epoch)
                .execute(&mut *tx)
                .await
                .context(DatabaseSnafu {
                    message: "prune_expired_metadata (delete orphaned replicas)",
                })?;

                let actual_pruned = del_ext.rows_affected();
                stats.extents_pruned += actual_pruned;
                stats.replicas_pruned += del_rep.rows_affected();
                stats.streams_trimmed += 1;
                remaining_budget = remaining_budget.saturating_sub(pruned_for_stream);
            }

            tx.commit().await.context(DatabaseSnafu {
                message: "prune_expired_metadata (commit)",
            })?;
        }

        Ok(stats)
    }

    /// Fetch lightweight cluster inventory counts for Prometheus/OTLP metrics (`CARBON-015`).
    pub async fn get_inventory_metrics(&self) -> Result<ClusterInventorySnapshot, StorageError> {
        let mut snap = ClusterInventorySnapshot::default();

        let node_rows = sqlx::query("SELECT state, COUNT(*) AS cnt FROM node GROUP BY state")
            .fetch_all(&self.pool)
            .await
            .context(DatabaseSnafu {
                message: "get_inventory_metrics (nodes)",
            })?;
        for r in node_rows {
            let state = r.get::<i8, _>("state") as u8;
            let cnt = r.get::<i64, _>("cnt").max(0) as u64;
            if state == NodeState::Alive.as_u8() {
                snap.nodes_alive += cnt;
            } else if state == NodeState::Draining.as_u8() {
                snap.nodes_draining += cnt;
            } else {
                snap.nodes_dead += cnt;
            }
        }

        let stream_row = sqlx::query("SELECT COUNT(*) AS cnt FROM stream")
            .fetch_one(&self.pool)
            .await
            .context(DatabaseSnafu {
                message: "get_inventory_metrics (streams)",
            })?;
        snap.streams_total = stream_row.get::<i64, _>("cnt").max(0) as u64;

        let extent_rows = sqlx::query("SELECT state, COUNT(*) AS cnt FROM extent GROUP BY state")
            .fetch_all(&self.pool)
            .await
            .context(DatabaseSnafu {
                message: "get_inventory_metrics (extents)",
            })?;
        for r in extent_rows {
            let state = ExtentState::from_u8(r.get::<i8, _>("state") as u8);
            let cnt = r.get::<i64, _>("cnt").max(0) as u64;
            match state {
                Some(ExtentState::Active) => snap.extents_active += cnt,
                Some(ExtentState::Sealed) => snap.extents_sealed += cnt,
                Some(ExtentState::Flushed) => snap.extents_flushed += cnt,
                Some(ExtentState::Unspecified) | None => {}
            }
        }

        Ok(snap)
    }
}
