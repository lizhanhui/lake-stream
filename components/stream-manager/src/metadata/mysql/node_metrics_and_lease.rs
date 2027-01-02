use std::collections::HashMap;

use super::DatabaseSnafu;
use common::errors::StorageError;
use common::types::{Epoch, ExtentId, ExtentState, NodeDetail, NodeMetrics, NodeState, StreamId};
use snafu::ResultExt;
use sqlx::Row;

use super::{LeaderEndpoint, MySqlMetadataBackend, NodeRow, StaleExtentRow};

impl MySqlMetadataBackend {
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
                "SELECT node_id, addr, heartbeat_interval_ms, state, drain_mode, availability_zone, \
                        placement_group, incarnation_id, journal_enabled, \
                        GREATEST(0, COALESCE(TIMESTAMPDIFF(MICROSECOND, last_heartbeat, NOW(3)), 0)) AS hb_age_us \
                 FROM node WHERE node_id = ?",
            )
            .bind(nid)
            .fetch_all(&self.pool)
            .await
        } else {
            sqlx::query(
                "SELECT node_id, addr, heartbeat_interval_ms, state, drain_mode, availability_zone, \
                        placement_group, incarnation_id, journal_enabled, \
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
        .bind(ExtentState::Mutable.as_u8())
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
        .bind(ExtentState::Mutable.as_u8())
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
               WHERE s.storage_class IN (1, 2) \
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
        .bind(ExtentState::Immutable.as_u8())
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
                 WHERE s.storage_class IN (1, 2) \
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
        .bind(ExtentState::Immutable.as_u8())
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
               SELECT e.stream_id, e.extent_id, e.epoch, s.replication_factor, \
                      COALESCE(SUM(CASE \
                        WHEN n.state = ? \
                         AND (r.node_incarnation = 0 OR r.node_incarnation = n.incarnation_id) \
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
        .bind(NodeState::Alive.as_u8())
        .bind(ExtentState::Mutable.as_u8())
        .bind(super::ActivationState::Ready.as_u8())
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
            let drain_mode = if state == NodeState::Draining {
                r.try_get::<Option<u8>, _>("drain_mode")
                    .ok()
                    .flatten()
                    .and_then(common::types::IsolateMode::from_u8)
            } else {
                None
            };
            let availability_zone: String = r.get("availability_zone");
            let placement_group: String = r.get("placement_group");
            let incarnation_id: u64 = r.get("incarnation_id");
            let journal_enabled = r
                .try_get::<u8, _>("journal_enabled")
                .or_else(|_| r.try_get::<i8, _>("journal_enabled").map(|v| v as u8))
                .unwrap_or(0)
                != 0;
            let hb_age_us = r.get::<i64, _>("hb_age_us").max(0) as u64;
            let last_heartbeat_age_ms = hb_age_us / 1000;

            let (active_primary_count, active_secondary_count) =
                active_counts.get(&node_id).copied().unwrap_or((0, 0));
            let blocking_secondary_count = blocking_secondary_counts
                .get(&node_id)
                .copied()
                .unwrap_or(0);
            let (unflushed_immutable_s3_count, blocking_sealed_s3_count) =
                sealed_counts.get(&node_id).copied().unwrap_or((0, 0));

            let (at_risk_immutable_s3_count, drain_safe) = if state == NodeState::Dead {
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
                drain_mode,
                availability_zone,
                placement_group,
                incarnation_id,
                heartbeat_interval_ms,
                last_heartbeat_age_ms,
                active_primary_count,
                active_secondary_count,
                unflushed_immutable_s3_count,
                at_risk_immutable_s3_count,
                drain_safe,
                journal_enabled,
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
    pub async fn get_stale_immutable_extents(
        &self,
        threshold_secs: u64,
    ) -> Result<Vec<StaleExtentRow>, StorageError> {
        let rows = sqlx::query(
            "SELECT e.stream_id, e.extent_id, e.epoch, e.start_offset, e.end_offset \
             FROM extent e \
             JOIN stream s ON e.stream_id = s.stream_id \
             WHERE e.state = ? \
               AND e.start_offset < e.end_offset \
               AND e.immutable_at IS NOT NULL \
               AND e.immutable_at < NOW(3) - INTERVAL ? SECOND \
               AND s.storage_class IN (1, 2) \
               AND s.replication_factor >= 1 \
             ORDER BY e.immutable_at ASC",
        )
        .bind(ExtentState::Immutable.as_u8())
        .bind(threshold_secs as i64)
        .fetch_all(&self.pool)
        .await
        .context(DatabaseSnafu {
            message: "get_stale_immutable_extents",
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
    pub(super) fn map_node_row(r: sqlx::mysql::MySqlRow) -> NodeRow {
        let state_val = r.get::<i8, _>("state") as u8;
        let state = NodeState::from_u8(state_val).unwrap_or(NodeState::Unspecified);
        let drain_mode = if state == NodeState::Draining {
            r.try_get::<Option<u8>, _>("drain_mode")
                .ok()
                .flatten()
                .and_then(common::types::IsolateMode::from_u8)
        } else {
            None
        };
        let incarnation_id = r
            .try_get::<u64, _>("incarnation_id")
            .or_else(|_| r.try_get::<i64, _>("incarnation_id").map(|v| v as u64))
            .unwrap_or(0);
        let journal_enabled = r
            .try_get::<u8, _>("journal_enabled")
            .or_else(|_| r.try_get::<i8, _>("journal_enabled").map(|v| v as u8))
            .unwrap_or(0)
            != 0;
        NodeRow {
            node_id: r.get("node_id"),
            addr: r.get("addr"),
            heartbeat_interval_ms: r.get("heartbeat_interval_ms"),
            state,
            drain_mode,
            availability_zone: r.get("availability_zone"),
            placement_group: r.get("placement_group"),
            incarnation_id,
            journal_enabled,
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

    /// Try to acquire the leadership lease, publishing `peer_addr` (`raft_port`)
    /// so Follower SMs can forward frames directly to the Leader.
    pub async fn try_acquire_leadership(
        &self,
        node_id: &str,
        peer_addr: &str,
        lease_duration_secs: u32,
    ) -> Result<bool, StorageError> {
        let result = sqlx::query(
            "UPDATE stream_manager_leadership \
             SET generation = generation + IF(lease_until < NOW(3) OR node_id <> ?, 1, 0), node_id = ?, peer_addr = ?, lease_until = DATE_ADD(NOW(3), INTERVAL ? SECOND) \
             WHERE id = 1 AND (lease_until < NOW(3) OR node_id = ?)",
        )
        .bind(node_id)
        .bind(node_id)
        .bind(peer_addr)
        .bind(lease_duration_secs)
        .bind(node_id)
        .execute(&self.pool)
        .await
        .context(DatabaseSnafu {
            message: "acquire_leadership",
        })?;

        Ok(result.rows_affected() > 0)
    }

    /// Renew the leadership lease and refresh `peer_addr`.
    pub async fn renew_leadership(
        &self,
        node_id: &str,
        peer_addr: &str,
        lease_duration_secs: u32,
    ) -> Result<bool, StorageError> {
        let result = sqlx::query(
            "UPDATE stream_manager_leadership \
             SET generation = generation + IF(lease_until < NOW(3), 1, 0), peer_addr = ?, lease_until = DATE_ADD(NOW(3), INTERVAL ? SECOND) \
             WHERE id = 1 AND node_id = ?",
        )
        .bind(peer_addr)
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
             SET node_id = '', peer_addr = '', lease_until = '2000-01-01 00:00:00' \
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

    /// Return the current leader's `node_id` and internal `peer_addr` if the lease is active.
    pub async fn get_leader_endpoint(&self) -> Result<Option<LeaderEndpoint>, StorageError> {
        let row: Option<(String, String)> = sqlx::query_as(
            "SELECT node_id, peer_addr FROM stream_manager_leadership \
             WHERE id = 1 AND node_id != '' AND lease_until >= NOW(3)",
        )
        .fetch_optional(&self.pool)
        .await
        .context(DatabaseSnafu {
            message: "get_leader_endpoint",
        })?;
        Ok(row.map(|(node_id, peer_addr)| LeaderEndpoint { node_id, peer_addr }))
    }

    /// Return the current leader's node_id if the lease is still active.
    pub async fn get_leader(&self) -> Result<Option<String>, StorageError> {
        Ok(self.get_leader_endpoint().await?.map(|ep| ep.node_id))
    }

    /// Combined heartbeat + node metrics update helper (avoids double Raft round-trips
    /// under the Raft backend; runs `update_heartbeat` + best-effort `persist_node_metrics` on MySQL).
    pub async fn heartbeat_and_persist_metrics(
        &self,
        node_id: &str,
        metrics: &NodeMetrics,
    ) -> Result<(), StorageError> {
        self.update_heartbeat(node_id).await?;
        if let Err(e) = self.persist_node_metrics(node_id, metrics).await {
            log::warn!("failed to persist node metrics for {node_id}: {e}");
        }
        Ok(())
    }
}
