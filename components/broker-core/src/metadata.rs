use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

use log::info;
use snafu::ResultExt;
use sqlx::mysql::{MySqlConnectOptions, MySqlPoolOptions};
use sqlx::{MySqlPool, Row};

use crate::errors::{BrokerError, DatabaseSnafu, InternalSnafu, MigrationSnafu};

mod embedded {
    use refinery::embed_migrations;
    embed_migrations!("./migrations");
}

/// Returns `true` for transient MySQL / OceanBase InnoDB lock or serialization errors
/// (`1213` deadlock, `1205` lock wait timeout, SQLSTATE `40001`).
pub fn is_retryable_mysql_lock_error(err: &BrokerError) -> bool {
    let BrokerError::Database { error, .. } = err else {
        return false;
    };
    if let sqlx::Error::Database(db_err) = error {
        matches!(
            db_err.code().as_deref(),
            Some("1213") | Some("1205") | Some("40001")
        )
    } else {
        false
    }
}

/// MySQL / OceanBase (MySQL-mode) metadata store for the stateless `lake-broker` tier.
///
/// Uses an isolated refinery migration history table (`broker_schema_history`)
/// and dedicated advisory lock (`lake_broker_migrate`) so it cleanly coexists
/// alongside LakeStream's `StreamManager` tables in the same database.
#[derive(Clone)]
pub struct BrokerMetadataStore {
    pool: MySqlPool,
    /// Base URL (without `charset=...`) retained for Refinery migrations (`mysql_async`).
    url: String,
    /// Deterministic test failpoint: remaining route-delta writes to fail.
    fail_next_route_writes: Arc<AtomicUsize>,
    /// Counter of injected route-delta failures (for regression assertions).
    route_write_failures_injected: Arc<AtomicUsize>,
}

impl BrokerMetadataStore {
    pub async fn connect(url: &str, max_connections: u32) -> Result<Self, BrokerError> {
        // MySQL/OceanBase servers with binary collations return VARCHAR columns as VARBINARY,
        // which sqlx refuses to decode into Rust String. Force utf8mb4 on both URL & options
        // (matching StreamManager's MetadataStore::connect).
        let sqlx_url = if url.contains('?') {
            format!("{url}&charset=utf8mb4")
        } else {
            format!("{url}?charset=utf8mb4")
        };
        let options: MySqlConnectOptions = sqlx_url
            .parse::<MySqlConnectOptions>()
            .map_err(|e| {
                InternalSnafu {
                    message: format!("parse broker metadata MySQL URL: {e}"),
                }
                .build()
            })?
            .charset("utf8mb4")
            // Keep below OceanBase's default `open_cursors = 50` per session.
            .statement_cache_capacity(32);

        let pool = MySqlPoolOptions::new()
            .max_connections(max_connections.max(2))
            .connect_with(options)
            .await
            .context(DatabaseSnafu {
                message: "connect broker metadata MySQL pool",
            })?;
        Ok(Self {
            pool,
            url: url.to_string(),
            fail_next_route_writes: Arc::new(AtomicUsize::new(0)),
            route_write_failures_injected: Arc::new(AtomicUsize::new(0)),
        })
    }

    pub fn pool(&self) -> &MySqlPool {
        &self.pool
    }

    /// Arm a deterministic transient failure on the next `count` calls to
    /// [`Self::apply_broker_route_deltas`] (used by fault-injection regression tests).
    pub fn arm_fail_route_writes(&self, count: usize) {
        self.fail_next_route_writes.store(count, Ordering::Relaxed);
    }

    /// Number of route-delta failures injected via [`Self::arm_fail_route_writes`].
    pub fn route_write_failures_injected(&self) -> usize {
        self.route_write_failures_injected.load(Ordering::Relaxed)
    }

    /// List all persisted subscription route filters for `(broker_id, incarnation_id)`.
    pub async fn list_broker_routes(
        &self,
        broker_id: i32,
        incarnation_id: u64,
    ) -> Result<Vec<String>, BrokerError> {
        let rows = sqlx::query(
            "SELECT topic_filter FROM broker_sub_route \
             WHERE broker_id = ? AND incarnation_id = ?",
        )
        .bind(broker_id)
        .bind(incarnation_id)
        .fetch_all(&self.pool)
        .await
        .context(DatabaseSnafu {
            message: "list broker subscription routes",
        })?;
        let mut filters = Vec::with_capacity(rows.len());
        for row in rows {
            let bytes: Vec<u8> = row.try_get("topic_filter").context(DatabaseSnafu {
                message: "decode broker_sub_route.topic_filter",
            })?;
            if let Ok(s) = String::from_utf8(bytes) {
                filters.push(s);
            }
        }
        Ok(filters)
    }

    /// Persist `0 -> 1` and `1 -> 0` broker subscription route deltas atomically in MySQL.
    pub async fn apply_broker_route_deltas(
        &self,
        broker_id: i32,
        incarnation_id: u64,
        added: &[String],
        removed: &[String],
    ) -> Result<(), BrokerError> {
        if added.is_empty() && removed.is_empty() {
            return Ok(());
        }
        let mut prev = self.fail_next_route_writes.load(Ordering::Relaxed);
        while prev > 0 {
            match self.fail_next_route_writes.compare_exchange_weak(
                prev,
                prev - 1,
                Ordering::AcqRel,
                Ordering::Relaxed,
            ) {
                Ok(_) => {
                    self.route_write_failures_injected
                        .fetch_add(1, Ordering::Relaxed);
                    return InternalSnafu {
                        message: "injected broker_sub_route write failure",
                    }
                    .fail();
                }
                Err(cur) => prev = cur,
            }
        }

        let mut tx = self.pool.begin().await.context(DatabaseSnafu {
            message: "begin broker_sub_route delta txn",
        })?;
        for f in added {
            sqlx::query(
                "INSERT IGNORE INTO broker_sub_route (broker_id, incarnation_id, topic_filter) \
                 VALUES (?, ?, ?)",
            )
            .bind(broker_id)
            .bind(incarnation_id)
            .bind(f.as_bytes())
            .execute(&mut *tx)
            .await
            .context(DatabaseSnafu {
                message: "insert broker_sub_route",
            })?;
        }
        for f in removed {
            sqlx::query(
                "DELETE FROM broker_sub_route \
                 WHERE broker_id = ? AND incarnation_id = ? AND topic_filter = ?",
            )
            .bind(broker_id)
            .bind(incarnation_id)
            .bind(f.as_bytes())
            .execute(&mut *tx)
            .await
            .context(DatabaseSnafu {
                message: "delete broker_sub_route",
            })?;
        }
        tx.commit().await.context(DatabaseSnafu {
            message: "commit broker_sub_route delta txn",
        })?;
        Ok(())
    }

    /// Delete all persisted subscription routes (normal and shared) owned by a dead broker incarnation.
    pub async fn delete_broker_routes(
        &self,
        broker_id: i32,
        incarnation_id: u64,
    ) -> Result<(), BrokerError> {
        sqlx::query("DELETE FROM broker_sub_route WHERE broker_id = ? AND incarnation_id = ?")
            .bind(broker_id)
            .bind(incarnation_id)
            .execute(&self.pool)
            .await
            .context(DatabaseSnafu {
                message: "delete dead broker subscription routes",
            })?;
        sqlx::query(
            "DELETE FROM broker_shared_sub_route WHERE broker_id = ? AND incarnation_id = ?",
        )
        .bind(broker_id)
        .bind(incarnation_id)
        .execute(&self.pool)
        .await
        .context(DatabaseSnafu {
            message: "delete dead broker shared subscription routes",
        })?;
        Ok(())
    }

    /// List all persisted `$share` subscription weights for `(broker_id, incarnation_id)`.
    pub async fn list_broker_shared_routes(
        &self,
        broker_id: i32,
        incarnation_id: u64,
    ) -> Result<Vec<(String, String, u32)>, BrokerError> {
        let rows = sqlx::query(
            "SELECT share_group, topic_filter, local_members FROM broker_shared_sub_route \
             WHERE broker_id = ? AND incarnation_id = ?",
        )
        .bind(broker_id)
        .bind(incarnation_id)
        .fetch_all(&self.pool)
        .await
        .context(DatabaseSnafu {
            message: "list broker shared subscription routes",
        })?;
        let mut out = Vec::with_capacity(rows.len());
        for row in rows {
            let group_bytes: Vec<u8> = row.try_get("share_group").context(DatabaseSnafu {
                message: "decode broker_shared_sub_route.share_group",
            })?;
            let filter_bytes: Vec<u8> = row.try_get("topic_filter").context(DatabaseSnafu {
                message: "decode broker_shared_sub_route.topic_filter",
            })?;
            let members: u32 = row.try_get("local_members").context(DatabaseSnafu {
                message: "decode broker_shared_sub_route.local_members",
            })?;
            if let (Ok(g), Ok(f)) = (
                String::from_utf8(group_bytes),
                String::from_utf8(filter_bytes),
            ) {
                out.push((g, f, members));
            }
        }
        Ok(out)
    }

    /// Persist updated `$share` subscription weights (`0` deletes, `> 0` upserts) for a broker.
    pub async fn apply_broker_shared_route_deltas(
        &self,
        broker_id: i32,
        incarnation_id: u64,
        updates: &[(String, String, u32)],
    ) -> Result<(), BrokerError> {
        if updates.is_empty() {
            return Ok(());
        }
        let mut tx = self.pool.begin().await.context(DatabaseSnafu {
            message: "begin broker_shared_sub_route delta txn",
        })?;
        for (group, filter, members) in updates {
            if *members == 0 {
                sqlx::query(
                    "DELETE FROM broker_shared_sub_route \
                     WHERE broker_id = ? AND incarnation_id = ? \
                       AND share_group = ? AND topic_filter = ?",
                )
                .bind(broker_id)
                .bind(incarnation_id)
                .bind(group.as_bytes())
                .bind(filter.as_bytes())
                .execute(&mut *tx)
                .await
                .context(DatabaseSnafu {
                    message: "delete broker_shared_sub_route",
                })?;
            } else {
                sqlx::query(
                    "INSERT INTO broker_shared_sub_route \
                     (broker_id, incarnation_id, share_group, topic_filter, local_members) \
                     VALUES (?, ?, ?, ?, ?) \
                     ON DUPLICATE KEY UPDATE local_members = VALUES(local_members)",
                )
                .bind(broker_id)
                .bind(incarnation_id)
                .bind(group.as_bytes())
                .bind(filter.as_bytes())
                .bind(*members)
                .execute(&mut *tx)
                .await
                .context(DatabaseSnafu {
                    message: "upsert broker_shared_sub_route",
                })?;
            }
        }
        tx.commit().await.context(DatabaseSnafu {
            message: "commit broker_shared_sub_route delta txn",
        })?;
        Ok(())
    }

    pub async fn ping(&self) -> Result<(), BrokerError> {
        sqlx::query("SELECT 1")
            .execute(&self.pool)
            .await
            .context(DatabaseSnafu {
                message: "ping broker metadata database",
            })?;
        Ok(())
    }

    /// Apply embedded broker schema migrations under a dedicated MySQL advisory lock.
    pub async fn migrate(&self) -> Result<(), BrokerError> {
        let mut lock_conn = self.pool.acquire().await.context(DatabaseSnafu {
            message: "acquire connection for broker migration lock",
        })?;
        let lock_row = sqlx::query("SELECT GET_LOCK('lake_broker_migrate', 30) AS acquired")
            .fetch_one(&mut *lock_conn)
            .await
            .context(DatabaseSnafu {
                message: "acquire MySQL advisory lock 'lake_broker_migrate'",
            })?;
        let acquired = lock_row
            .try_get::<Option<i64>, _>("acquired")
            .ok()
            .flatten()
            .unwrap_or(0);
        if acquired != 1 {
            return MigrationSnafu {
                message: "timed out waiting for MySQL advisory lock 'lake_broker_migrate'",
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
                .set_migration_table_name("broker_schema_history")
                .run_async(&mut pool)
                .await
                .map_err(|e| {
                    MigrationSnafu {
                        message: format!("broker migration failed: {e}"),
                    }
                    .build()
                });
            let _ = pool.disconnect().await;
            run_res?;
            Ok::<(), BrokerError>(())
        }
        .await;

        let _ = sqlx::query("SELECT RELEASE_LOCK('lake_broker_migrate')")
            .execute(&mut *lock_conn)
            .await;

        migrate_result?;
        info!("broker metadata migrations applied");
        Ok(())
    }
}
