use std::collections::HashSet;
use std::time::Duration;

use snafu::ResultExt;
use sqlx::{MySqlConnection, Row};

use super::{BROKER_STATE_ALIVE, BROKER_STATE_DEAD, BrokerNodeInfo};
use crate::config::BoundBrokerPorts;
use crate::errors::{BrokerError, DatabaseSnafu, InternalSnafu};
use crate::metadata::BrokerMetadataStore;

/// In a session transaction, check the locked registry row and return the
/// first confirmed death time, never the time of this particular takeover.
/// An absent row or an apparently stale heartbeat is not a death decision.
pub async fn owner_death_ms(
    conn: &mut MySqlConnection,
    broker_id: i32,
    incarnation_id: u64,
) -> Result<Option<u64>, BrokerError> {
    let row: Option<(u64, u8)> = sqlx::query_as(
        "SELECT incarnation_id, state FROM broker_node WHERE broker_id = ? LOCK IN SHARE MODE",
    )
    .bind(broker_id)
    .fetch_optional(&mut *conn)
    .await
    .context(DatabaseSnafu {
        message: "check broker incarnation",
    })?;
    if !row.is_some_and(|(current, state)| current != incarnation_id || state == BROKER_STATE_DEAD)
    {
        return Ok(None);
    }
    // Explicit administrative fencing may have changed the row directly.
    // The unique key serializes competing first observations in that case.
    record_death(conn, broker_id, incarnation_id).await?;
    sqlx::query_scalar(
        "SELECT died_at_ms FROM broker_incarnation_death
         WHERE broker_id = ? AND incarnation_id = ? LOCK IN SHARE MODE",
    )
    .bind(broker_id)
    .bind(incarnation_id)
    .fetch_one(conn)
    .await
    .map(Some)
    .context(DatabaseSnafu {
        message: "read confirmed broker death time",
    })
}

async fn record_death(
    conn: &mut MySqlConnection,
    broker_id: i32,
    incarnation_id: u64,
) -> Result<(), BrokerError> {
    sqlx::query(
        "INSERT INTO broker_incarnation_death (broker_id, incarnation_id, died_at_ms)
         VALUES (?, ?, CAST(UNIX_TIMESTAMP(CURRENT_TIMESTAMP(3)) * 1000 AS UNSIGNED))
         ON DUPLICATE KEY UPDATE died_at_ms = died_at_ms",
    )
    .bind(broker_id)
    .bind(incarnation_id)
    .execute(conn)
    .await
    .context(DatabaseSnafu {
        message: "record first broker incarnation death",
    })?;
    Ok(())
}

/// `ttl = None` is reserved for explicit shutdown of the local incarnation.
pub(super) async fn mark_dead(
    store: &BrokerMetadataStore,
    broker_id: i32,
    incarnation_id: u64,
    ttl: Option<Duration>,
) -> Result<Option<u64>, BrokerError> {
    let mut tx = store.pool().begin().await.context(DatabaseSnafu {
        message: "begin broker death decision",
    })?;
    sqlx::query(
        "UPDATE broker_node SET state = ?
         WHERE broker_id = ? AND incarnation_id = ? AND state = ?
           AND (? OR last_heartbeat < DATE_SUB(NOW(3), INTERVAL ? MICROSECOND))",
    )
    .bind(BROKER_STATE_DEAD)
    .bind(broker_id)
    .bind(incarnation_id)
    .bind(BROKER_STATE_ALIVE)
    .bind(ttl.is_none())
    .bind(ttl.map(ttl_micros).unwrap_or_default())
    .execute(&mut *tx)
    .await
    .context(DatabaseSnafu {
        message: "fence broker incarnation",
    })?;
    let died_at = owner_death_ms(&mut tx, broker_id, incarnation_id).await?;
    tx.commit().await.context(DatabaseSnafu {
        message: "commit broker death decision",
    })?;
    Ok(died_at)
}

/// Authoritative cluster wall clock (Unix milliseconds) from the metadata store.
pub async fn cluster_now_ms(store: &BrokerMetadataStore) -> Result<u64, BrokerError> {
    sqlx::query_scalar("SELECT CAST(UNIX_TIMESTAMP(CURRENT_TIMESTAMP(3)) * 1000 AS UNSIGNED)")
        .fetch_one(store.pool())
        .await
        .context(DatabaseSnafu {
            message: "read authoritative cluster clock",
        })
}

/// Read confirmed incarnation death time together with the authoritative cluster clock.
pub async fn owner_death_and_now(
    store: &BrokerMetadataStore,
    broker_id: i32,
    incarnation_id: u64,
) -> Result<(Option<u64>, u64), BrokerError> {
    let mut tx = store.pool().begin().await.context(DatabaseSnafu {
        message: "begin broker death/clock read",
    })?;
    let death = owner_death_ms(&mut tx, broker_id, incarnation_id).await?;
    let now: u64 =
        sqlx::query_scalar("SELECT CAST(UNIX_TIMESTAMP(CURRENT_TIMESTAMP(3)) * 1000 AS UNSIGNED)")
            .fetch_one(&mut *tx)
            .await
            .context(DatabaseSnafu {
                message: "read cluster clock with broker death",
            })?;
    let _ = tx.rollback().await;
    Ok((death, now))
}

/// Collect expired `broker_incarnation_death` rows (> 24 h old) except any `(broker_id,
/// incarnation_id)` still referenced by active sessions or staging Wills in `active_owners`.
pub async fn gc_incarnation_deaths_except(
    store: &BrokerMetadataStore,
    active_owners: &HashSet<(i32, u64)>,
) -> Result<(), BrokerError> {
    let expired: Vec<(i32, u64, u64)> = sqlx::query_as(
        "SELECT d.broker_id, d.incarnation_id, d.died_at_ms FROM broker_incarnation_death d
         WHERE d.died_at_ms < CAST(UNIX_TIMESTAMP(NOW(3) - INTERVAL 1 DAY) * 1000 AS UNSIGNED)
         ORDER BY d.died_at_ms LIMIT 256",
    )
    .fetch_all(store.pool())
    .await
    .context(DatabaseSnafu {
        message: "discover unreferenced broker deaths",
    })?;
    let deletable: Vec<(i32, u64, u64)> = expired
        .into_iter()
        .filter(|(broker, incarnation, _)| !active_owners.contains(&(*broker, *incarnation)))
        .collect();
    if deletable.is_empty() {
        return Ok(());
    }
    let mut delete = sqlx::QueryBuilder::<sqlx::MySql>::new(
        "DELETE FROM broker_incarnation_death WHERE (broker_id, incarnation_id, died_at_ms) IN",
    );
    delete.push_tuples(deletable, |mut row, (broker, incarnation, when)| {
        row.push_bind(broker).push_bind(incarnation).push_bind(when);
    });
    delete
        .build()
        .persistent(false)
        .execute(store.pool())
        .await
        .context(DatabaseSnafu {
            message: "collect unreferenced broker deaths",
        })?;
    Ok(())
}

#[allow(clippy::too_many_arguments)]
pub(super) async fn upsert_broker_node(
    store: &BrokerMetadataStore,
    broker_id: i32,
    host: &str,
    ports: BoundBrokerPorts,
    ps_endpoint: &str,
    sqs_enabled: bool,
    rack: &str,
    incarnation_id: u64,
) -> Result<(), BrokerError> {
    let mut tx = store.pool().begin().await.context(DatabaseSnafu {
        message: "begin broker registration",
    })?;
    // Acquire an exclusive lock even when two new processes start with the
    // same configured ID. Do not overwrite an incarnation before recording it.
    sqlx::query(
        "INSERT INTO broker_node (broker_id, host, kafka_port, mqtt_port, mesh_port, ps_endpoint, sqs_enabled, rack, incarnation_id, last_heartbeat, state)
         VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, NOW(3), ?)
         ON DUPLICATE KEY UPDATE broker_id = broker_id",
    )
    .bind(broker_id)
    .bind(host)
    .bind(ports.kafka_port)
    .bind(ports.mqtt_port)
    .bind(ports.mesh_port)
    .bind(ps_endpoint)
    .bind(u8::from(sqs_enabled))
    .bind(rack)
    .bind(incarnation_id)
    .bind(BROKER_STATE_ALIVE)
    .execute(&mut *tx)
    .await
    .context(DatabaseSnafu {
        message: "upsert broker_node",
    })?;
    let previous: u64 =
        sqlx::query_scalar("SELECT incarnation_id FROM broker_node WHERE broker_id = ? FOR UPDATE")
            .bind(broker_id)
            .fetch_one(&mut *tx)
            .await
            .context(DatabaseSnafu {
                message: "read previous broker incarnation",
            })?;
    if previous != incarnation_id {
        record_death(&mut tx, broker_id, previous).await?;
        sqlx::query(
            "UPDATE broker_node SET host = ?, kafka_port = ?, mqtt_port = ?, mesh_port = ?,
                    ps_endpoint = ?, sqs_enabled = ?, rack = ?, incarnation_id = ?, last_heartbeat = NOW(3), state = ?
             WHERE broker_id = ?",
        )
        .bind(host)
        .bind(ports.kafka_port)
        .bind(ports.mqtt_port)
        .bind(ports.mesh_port)
        .bind(ps_endpoint)
        .bind(u8::from(sqs_enabled))
        .bind(rack)
        .bind(incarnation_id)
        .bind(BROKER_STATE_ALIVE)
        .bind(broker_id)
        .execute(&mut *tx)
        .await
        .context(DatabaseSnafu {
            message: "replace broker incarnation",
        })?;
    }
    tx.commit().await.context(DatabaseSnafu {
        message: "commit broker registration",
    })
}

pub(super) async fn allocate_and_register_broker_node(
    store: &BrokerMetadataStore,
    host: &str,
    ports: BoundBrokerPorts,
    ps_endpoint: &str,
    sqs_enabled: bool,
    rack: &str,
    incarnation_id: u64,
) -> Result<i32, BrokerError> {
    for _ in 0..16 {
        let row = sqlx::query("SELECT COALESCE(MAX(broker_id), 0) + 1 AS next_id FROM broker_node")
            .fetch_one(store.pool())
            .await
            .context(DatabaseSnafu {
                message: "select next broker_id",
            })?;
        let candidate: i64 = row.try_get("next_id").unwrap_or(1);
        let broker_id = candidate.max(1) as i32;

        let res = sqlx::query(
            "INSERT INTO broker_node (broker_id, host, kafka_port, mqtt_port, mesh_port, ps_endpoint, sqs_enabled, rack, incarnation_id, last_heartbeat, state)
             VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, NOW(3), ?)",
        )
        .bind(broker_id)
        .bind(host)
        .bind(ports.kafka_port)
        .bind(ports.mqtt_port)
        .bind(ports.mesh_port)
        .bind(ps_endpoint)
        .bind(u8::from(sqs_enabled))
        .bind(rack)
        .bind(incarnation_id)
        .bind(BROKER_STATE_ALIVE)
        .execute(store.pool())
        .await;

        match res {
            Ok(_) => return Ok(broker_id),
            Err(sqlx::Error::Database(db_err)) if db_err.is_unique_violation() => continue,
            Err(e) => {
                return Err(e).context(DatabaseSnafu {
                    message: "insert auto-allocated broker_node",
                });
            }
        }
    }
    InternalSnafu {
        message: "failed to allocate unique broker_id after 16 attempts",
    }
    .fail()
}

pub(super) async fn update_broker_heartbeat(
    store: &BrokerMetadataStore,
    broker_id: i32,
    incarnation_id: u64,
) -> Result<bool, BrokerError> {
    let res = sqlx::query(
        "UPDATE broker_node SET last_heartbeat = NOW(3), state = ?
         WHERE broker_id = ? AND incarnation_id = ? AND state = ?",
    )
    .bind(BROKER_STATE_ALIVE)
    .bind(broker_id)
    .bind(incarnation_id)
    .bind(BROKER_STATE_ALIVE)
    .execute(store.pool())
    .await
    .context(DatabaseSnafu {
        message: "update broker_node heartbeat",
    })?;
    Ok(res.rows_affected() > 0)
}

fn ttl_micros(ttl: Duration) -> i64 {
    ttl.as_micros().min(i64::MAX as u128) as i64
}

pub(super) async fn fetch_live_brokers(
    store: &BrokerMetadataStore,
    broker_ttl: Duration,
) -> Result<Vec<BrokerNodeInfo>, BrokerError> {
    let rows = sqlx::query(
        "SELECT broker_id, host, kafka_port, mqtt_port, mesh_port, ps_endpoint, sqs_enabled, rack, incarnation_id
         FROM broker_node
         WHERE state = ? AND last_heartbeat >= DATE_SUB(NOW(3), INTERVAL ? MICROSECOND)
         ORDER BY broker_id ASC",
    )
    .bind(BROKER_STATE_ALIVE)
    .bind(ttl_micros(broker_ttl))
    .fetch_all(store.pool())
    .await
    .context(DatabaseSnafu {
        message: "fetch live broker_node rows",
    })?;

    Ok(rows
        .into_iter()
        .map(|r| BrokerNodeInfo {
            broker_id: r.get("broker_id"),
            host: r.get("host"),
            kafka_port: r.get::<u16, _>("kafka_port"),
            mqtt_port: r.get::<u16, _>("mqtt_port"),
            mesh_port: r.get::<u16, _>("mesh_port"),
            ps_endpoint: r.get("ps_endpoint"),
            sqs_enabled: r.get::<i8, _>("sqs_enabled") != 0,
            rack: r.get("rack"),
            incarnation_id: r.get("incarnation_id"),
        })
        .collect())
}
