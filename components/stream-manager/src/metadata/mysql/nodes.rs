use super::DatabaseSnafu;
use common::errors::{InternalSnafu, StorageError};
use common::types::{Epoch, ExtentId, ExtentState, NodeState, StreamId};
use snafu::ResultExt;
use sqlx::{Acquire, Row};

use crate::metadata::NodeRegistration;

use super::{MySqlMetadataBackend, NodeRow, StaleExtentRow};

impl MySqlMetadataBackend {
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
        let reg = NodeRegistration {
            node_id,
            addr,
            heartbeat_interval_ms,
            availability_zone,
            placement_group,
            incarnation_id,
            journal_enabled: false,
        };
        self.register_node_with_capabilities(&reg).await
    }

    pub async fn register_node_with_capabilities(
        &self,
        reg: &NodeRegistration<'_>,
    ) -> Result<(), StorageError> {
        let NodeRegistration {
            node_id,
            addr,
            heartbeat_interval_ms,
            availability_zone,
            placement_group,
            incarnation_id,
            journal_enabled,
        } = *reg;
        // If another node_id previously owned this exact addr, mark that stale
        // registration Dead so addr -> Alive/Draining node mapping remains unique.
        sqlx::query(
            "UPDATE node SET state = ?, drain_mode = NULL WHERE addr = ? AND node_id != ? AND state IN (?, ?)",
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
        // `drain_mode` and `state` MUST appear before `incarnation_id` so the conditionals
        // compare against the previously persisted `state` and `incarnation_id`.
        sqlx::query(
            "INSERT INTO node (node_id, addr, heartbeat_interval_ms, last_heartbeat, state, drain_mode, availability_zone, placement_group, incarnation_id, journal_enabled) \
             VALUES (?, ?, ?, NOW(3), ?, NULL, ?, ?, ?, ?) \
             ON DUPLICATE KEY UPDATE addr = VALUES(addr), \
             heartbeat_interval_ms = VALUES(heartbeat_interval_ms), \
             last_heartbeat = NOW(3), \
             drain_mode = IF(state = ? AND incarnation_id != 0 AND incarnation_id = VALUES(incarnation_id), drain_mode, NULL), \
             state = IF(state = ? AND incarnation_id != 0 AND incarnation_id = VALUES(incarnation_id), state, VALUES(state)), \
             availability_zone = VALUES(availability_zone), \
             placement_group = VALUES(placement_group), \
             incarnation_id = VALUES(incarnation_id), \
             journal_enabled = VALUES(journal_enabled)",
        )
        .bind(node_id)
        .bind(addr)
        .bind(heartbeat_interval_ms as i32)
        .bind(NodeState::Alive.as_u8())
        .bind(availability_zone)
        .bind(placement_group)
        .bind(incarnation_id)
        .bind(u8::from(journal_enabled))
        .bind(NodeState::Draining.as_u8())
        .bind(NodeState::Draining.as_u8())
        .execute(&self.pool)
        .await
        .context(DatabaseSnafu {
            message: "register_node_with_capabilities",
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
            "SELECT node_id, addr, heartbeat_interval_ms, state, drain_mode, availability_zone, placement_group, \
                    incarnation_id, journal_enabled \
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

    /// Get all currently `Draining` nodes along with their persisted `drain_mode`.
    pub async fn get_draining_nodes(&self) -> Result<Vec<NodeRow>, StorageError> {
        let rows = sqlx::query(
            "SELECT node_id, addr, heartbeat_interval_ms, state, drain_mode, availability_zone, placement_group, \
                    incarnation_id, journal_enabled \
             FROM node WHERE state = ? ORDER BY node_id ASC",
        )
        .bind(NodeState::Draining.as_u8())
        .fetch_all(&self.pool)
        .await
        .context(DatabaseSnafu {
            message: "get_draining_nodes",
        })?;

        Ok(rows.into_iter().map(Self::map_node_row).collect())
    }

    /// Get nodes whose last_heartbeat is older than 1.5x their declared interval
    /// using millisecond-accurate `NOW(3)` / `MICROSECOND` arithmetic.
    /// Includes both `Alive` and `Draining` nodes so a node that crashes or is
    /// forcefully reclaimed mid-drain transitions to `Dead`.
    pub async fn get_expired_nodes(&self) -> Result<Vec<NodeRow>, StorageError> {
        let rows = sqlx::query(
            "SELECT node_id, addr, heartbeat_interval_ms, state, drain_mode, availability_zone, placement_group \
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
        sqlx::query("UPDATE node SET state = ?, drain_mode = NULL WHERE node_id = ?")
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
            "SELECT node_id, addr, heartbeat_interval_ms, state, drain_mode, availability_zone, placement_group \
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
            "SELECT node_id, addr, heartbeat_interval_ms, state, drain_mode, availability_zone, placement_group \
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
            .map(|r| {
                let state = NodeState::from_u8(r.get::<i8, _>("state") as u8)
                    .unwrap_or(NodeState::Unspecified);
                let drain_mode = if state == NodeState::Draining {
                    r.try_get::<Option<u8>, _>("drain_mode")
                        .ok()
                        .flatten()
                        .and_then(common::types::IsolateMode::from_u8)
                } else {
                    None
                };
                NodeRow {
                    node_id: r.get("node_id"),
                    addr: r.get("addr"),
                    heartbeat_interval_ms: r.get("heartbeat_interval_ms"),
                    state,
                    drain_mode,
                    availability_zone: r.get("availability_zone"),
                    placement_group: r.get("placement_group"),
                    incarnation_id: 0,
                    journal_enabled: r
                        .try_get::<u8, _>("journal_enabled")
                        .or_else(|_| r.try_get::<i8, _>("journal_enabled").map(|v| v as u8))
                        .unwrap_or(0)
                        != 0,
                }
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

    /// Transition an `Alive` node to `Draining` with desired `mode` (idempotent if
    /// already `Draining`, updating `drain_mode` to `mode`).
    /// Rejects `Dead` or unknown nodes with a clear error.
    pub async fn mark_node_draining(
        &self,
        node_id: &str,
        mode: common::types::IsolateMode,
    ) -> Result<NodeRow, StorageError> {
        let mut conn = self.pool.acquire().await.context(DatabaseSnafu {
            message: "mark_node_draining acquire connection",
        })?;
        let mut tx = conn.begin().await.context(DatabaseSnafu {
            message: "mark_node_draining begin transaction",
        })?;

        let row = sqlx::query(
            "SELECT node_id, addr, heartbeat_interval_ms, state, drain_mode, availability_zone, placement_group \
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
            NodeState::Alive | NodeState::Draining => {
                sqlx::query("UPDATE node SET state = ?, drain_mode = ? WHERE node_id = ?")
                    .bind(NodeState::Draining.as_u8())
                    .bind(mode.as_u8())
                    .bind(node_id)
                    .execute(&mut *tx)
                    .await
                    .context(DatabaseSnafu {
                        message: "mark_node_draining update",
                    })?;
                node.state = NodeState::Draining;
                node.drain_mode = Some(mode);
            }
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
            "SELECT node_id, addr, heartbeat_interval_ms, state, drain_mode, availability_zone, placement_group \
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
                sqlx::query(
                    "UPDATE node SET state = ?, drain_mode = NULL, last_heartbeat = NOW(3) WHERE node_id = ?",
                )
                .bind(NodeState::Alive.as_u8())
                .bind(node_id)
                .execute(&mut *tx)
                .await
                .context(DatabaseSnafu {
                    message: "mark_node_alive_from_draining update",
                })?;
                node.state = NodeState::Alive;
                node.drain_mode = None;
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
        .bind(ExtentState::Mutable.as_u8())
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
    /// matching-incarnation replica on a `Draining` node (used by `NodeController`).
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
        .bind(ExtentState::Mutable.as_u8())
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
    /// `Draining` node (used by `StreamController` transition sweeps).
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
               AND s.storage_class IN (1, 2) \
               AND e.state = ? \
               AND e.start_offset < e.end_offset \
               AND (r.node_incarnation = 0 OR r.node_incarnation = n.incarnation_id) \
             ORDER BY e.stream_id ASC, e.extent_id ASC",
        )
        .bind(NodeState::Alive.as_u8())
        .bind(NodeState::Draining.as_u8())
        .bind(node_addr)
        .bind(ExtentState::Immutable.as_u8())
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
}
