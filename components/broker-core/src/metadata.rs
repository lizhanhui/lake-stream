use log::info;
use snafu::ResultExt;
use sqlx::mysql::{MySqlConnectOptions, MySqlPoolOptions};
use sqlx::{MySqlPool, Row};

use crate::errors::{BrokerError, DatabaseSnafu, InternalSnafu, MigrationSnafu};

mod embedded {
    use refinery::embed_migrations;
    embed_migrations!("./migrations");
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
        })
    }

    pub fn pool(&self) -> &MySqlPool {
        &self.pool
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
