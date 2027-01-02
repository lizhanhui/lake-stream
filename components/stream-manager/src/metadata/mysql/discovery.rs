use std::collections::HashMap;

use super::DatabaseSnafu;
use common::errors::StorageError;
use common::types::{
    Epoch, ExtentId, ExtentInfo, ExtentState, NodeState, Offset, ReplicaDetail, StreamId,
};
use snafu::ResultExt;
use sqlx::{Acquire, Row};

use super::{MySqlMetadataBackend, SeekTimestampDbResult};

impl MySqlMetadataBackend {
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
    /// Only extents whose epoch's `Advance` transition is activation `Ready`
    /// (`kind = 0`, `activation_state = ActivationState::Ready.as_u8()`) are
    /// visible to clients; internal seal logic uses unfiltered extent queries.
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
        let ready = super::ActivationState::Ready.as_u8();
        let extent_rows = if count == 0 {
            sqlx::query(
                "SELECT extent_id, stream_id, start_offset, end_offset, first_timestamp, max_timestamp, state, epoch, s3_key \
                 FROM extent WHERE stream_id = ? AND EXISTS (SELECT 1 FROM epoch_transition t WHERE t.stream_id = extent.stream_id AND t.epoch = extent.epoch AND t.kind = 0 AND t.activation_state = ?) ORDER BY extent_id DESC",
            )
            .bind(stream_id.0)
            .bind(ready)
            .fetch_all(&self.pool)
            .await
        } else {
            sqlx::query(
                "SELECT extent_id, stream_id, start_offset, end_offset, first_timestamp, max_timestamp, state, epoch, s3_key \
                 FROM extent WHERE stream_id = ? AND EXISTS (SELECT 1 FROM epoch_transition t WHERE t.stream_id = extent.stream_id AND t.epoch = extent.epoch AND t.kind = 0 AND t.activation_state = ?) ORDER BY extent_id DESC LIMIT ?",
            )
            .bind(stream_id.0)
            .bind(ready)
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
            qb.build().persistent(false).fetch_all(&self.pool).await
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
            "SELECT extent_id, stream_id, start_offset, end_offset, first_timestamp, max_timestamp, state, epoch, s3_key \
             FROM extent WHERE stream_id = ? AND extent_id = ? AND EXISTS (SELECT 1 FROM epoch_transition t WHERE t.stream_id = extent.stream_id AND t.epoch = extent.epoch AND t.kind = 0 AND t.activation_state = ?)",
        )
        .bind(stream_id.0)
        .bind(extent_id.0 as i64)
        .bind(super::ActivationState::Ready.as_u8())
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
    pub(super) async fn resolve_seek_replicas(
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

        let ready = super::ActivationState::Ready.as_u8();
        // Try sealed/flushed extents first: start_offset <= offset < end_offset.
        let row = sqlx::query(
            "SELECT extent_id, stream_id, start_offset, end_offset, first_timestamp, max_timestamp, state, epoch, s3_key \
             FROM extent \
             WHERE stream_id = ? AND state IN (?, ?) AND EXISTS (SELECT 1 FROM epoch_transition t WHERE t.stream_id = extent.stream_id AND t.epoch = extent.epoch AND t.kind = 0 AND t.activation_state = ?) \
               AND start_offset <= ? AND ? < end_offset \
             ORDER BY extent_id ASC LIMIT 1",
        )
        .bind(stream_id.0)
        .bind(ExtentState::Immutable.as_u8())
        .bind(ExtentState::Flushed.as_u8())
        .bind(ready)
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

        // Fall back to the Active extent where start_offset <= offset and activation is Ready.
        let row = sqlx::query(
            "SELECT extent_id, stream_id, start_offset, end_offset, first_timestamp, max_timestamp, state, epoch, s3_key \
             FROM extent \
             WHERE stream_id = ? AND state = ? AND EXISTS (SELECT 1 FROM epoch_transition t WHERE t.stream_id = extent.stream_id AND t.epoch = extent.epoch AND t.kind = 0 AND t.activation_state = ?) AND start_offset <= ? \
             ORDER BY extent_id DESC LIMIT 1",
        )
        .bind(stream_id.0)
        .bind(ExtentState::Mutable.as_u8())
        .bind(ready)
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
        // exists, so not-yet-Ready Active successors remain hidden):
        // when `offset` sits exactly at the latest `Sealed`/`Flushed` extent's
        // `end_offset` (and `>= trim_offset`), return that extent so readers
        // observe a clean empty EOF rather than `InvalidOffset`.
        let tail_row = sqlx::query(
            "SELECT extent_id, stream_id, start_offset, end_offset, first_timestamp, max_timestamp, state, epoch, s3_key \
             FROM extent \
             WHERE stream_id = ? AND state IN (?, ?) AND EXISTS (SELECT 1 FROM epoch_transition t WHERE t.stream_id = extent.stream_id AND t.epoch = extent.epoch AND t.kind = 0 AND t.activation_state = ?) \
               AND NOT EXISTS ( \
                 SELECT 1 FROM extent a WHERE a.stream_id = ? AND a.state = ? \
               ) \
             ORDER BY extent_id DESC LIMIT 1",
        )
        .bind(stream_id.0)
        .bind(ExtentState::Immutable.as_u8())
        .bind(ExtentState::Flushed.as_u8())
        .bind(ready)
        .bind(stream_id.0)
        .bind(ExtentState::Mutable.as_u8())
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
    ) -> Result<crate::metadata::types::EpochBootstrap, StorageError> {
        let row = sqlx::query(
            "SELECT s.trim_offset, s.producer_state, s.writer_token, \
                    (SELECT MAX(e.max_timestamp) FROM extent e \
                     WHERE e.stream_id = s.stream_id AND e.state IN (?, ?)) AS ts_floor \
             FROM stream s WHERE s.stream_id = ?",
        )
        .bind(ExtentState::Immutable.as_u8())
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
                let writer_token = r.get::<u64, _>("writer_token");
                Ok(crate::metadata::types::EpochBootstrap {
                    timestamp_floor_ms: ts_floor,
                    trim_offset,
                    producer_state,
                    writer_token,
                })
            }
            None => Ok(crate::metadata::types::EpochBootstrap::default()),
        }
    }

    /// Return `(timestamp_floor_ms, trim_offset)` for a stream so newly registered
    /// epoch replicas inherit a monotonic `LogAppendTime` floor across failovers
    /// and the current retention GC `trim_offset`.
    pub async fn get_stream_timestamp_floor_and_trim(
        &self,
        stream_id: StreamId,
    ) -> Result<(u64, u64), StorageError> {
        let b = self.get_stream_epoch_bootstrap(stream_id).await?;
        Ok((b.timestamp_floor_ms, b.trim_offset))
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
        enum TxOutcome {
            Sealed {
                trim_offset: u64,
                ext: super::ExtentRow,
            },
            Active {
                trim_offset: u64,
                ext: super::ExtentRow,
            },
            Tail {
                trim_offset: u64,
                max_end: u64,
            },
        }

        // Scope `conn` strictly inside the transaction block so the pooled
        // MySQL connection is always returned to `self.pool` before any
        // follow-up replica queries acquire a connection from the same pool.
        // Holding `conn` across `self.get_replicas_*` deadlocks the entire
        // pool for `acquire_timeout` (30s) whenever >= `max_connections`
        // concurrent `SeekTimestamp` RPCs arrive simultaneously.
        let outcome = {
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

            let ready = super::ActivationState::Ready.as_u8();
            // 1. Earliest retained non-empty Sealed/Flushed extent with max_timestamp >= target_ts.
            let sealed_row = sqlx::query(
                "SELECT extent_id, stream_id, start_offset, end_offset, first_timestamp, max_timestamp, state, epoch, s3_key \
                 FROM extent \
                 WHERE stream_id = ? AND state IN (?, ?) AND EXISTS (SELECT 1 FROM epoch_transition t WHERE t.stream_id = extent.stream_id AND t.epoch = extent.epoch AND t.kind = 0 AND t.activation_state = ?) \
                   AND end_offset > start_offset AND end_offset > ? \
                   AND max_timestamp >= ? \
                 ORDER BY extent_id ASC LIMIT 1",
            )
            .bind(stream_id.0)
            .bind(ExtentState::Immutable.as_u8())
            .bind(ExtentState::Flushed.as_u8())
            .bind(ready)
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
                TxOutcome::Sealed {
                    trim_offset,
                    ext: Self::map_extent_row(r),
                }
            } else {
                after_sealed_query().await;

                // 2. Fall back to the current Active extent (target_ts is in active epoch or tail).
                let active_row = sqlx::query(
                    "SELECT extent_id, stream_id, start_offset, end_offset, first_timestamp, max_timestamp, state, epoch, s3_key \
                     FROM extent \
                     WHERE stream_id = ? AND state = ? AND EXISTS (SELECT 1 FROM epoch_transition t WHERE t.stream_id = extent.stream_id AND t.epoch = extent.epoch AND t.kind = 0 AND t.activation_state = ?) \
                     ORDER BY extent_id DESC LIMIT 1",
                )
                .bind(stream_id.0)
                .bind(ExtentState::Mutable.as_u8())
                .bind(ready)
                .fetch_optional(&mut *tx)
                .await
                .context(DatabaseSnafu {
                    message: "seek_timestamp (active)",
                })?;

                if let Some(r) = active_row {
                    tx.commit().await.context(DatabaseSnafu {
                        message: "seek_timestamp (commit active)",
                    })?;
                    TxOutcome::Active {
                        trim_offset,
                        ext: Self::map_extent_row(r),
                    }
                } else {
                    // 3. No active extent (e.g. SealedOnly backpressure or empty stream): resolve tail offset.
                    let max_end: u64 = sqlx::query(
                        "SELECT COALESCE(MAX(end_offset), 0) AS max_end \
                         FROM extent WHERE stream_id = ? AND EXISTS (SELECT 1 FROM epoch_transition t WHERE t.stream_id = extent.stream_id AND t.epoch = extent.epoch AND t.kind = 0 AND t.activation_state = ?)",
                    )
                    .bind(stream_id.0)
                    .bind(ready)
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
                    TxOutcome::Tail {
                        trim_offset,
                        max_end,
                    }
                }
            }
        };

        match outcome {
            TxOutcome::Sealed { trim_offset, ext } => {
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
                Ok(Some(SeekTimestampDbResult {
                    trim_offset,
                    exact_match,
                    extents: vec![info],
                }))
            }
            TxOutcome::Active { trim_offset, ext } => {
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
                Ok(Some(SeekTimestampDbResult {
                    trim_offset,
                    exact_match: None,
                    extents: vec![info],
                }))
            }
            TxOutcome::Tail {
                trim_offset,
                max_end,
            } => Ok(Some(SeekTimestampDbResult {
                trim_offset,
                exact_match: Some((Offset(max_end.max(trim_offset)), None)),
                extents: Vec::new(),
            })),
        }
    }

    /// Bundled pre-seal metadata lookup: executes companion queries concurrently
    /// on the MySQL pool instead of serially.
    pub async fn get_seal_context(
        &self,
        stream_id: StreamId,
        expected_epoch: Epoch,
    ) -> Result<Option<super::SealContext>, StorageError> {
        let (stream_opt, current_epoch_res, mutable_opt, is_ready, old_replicas) = tokio::try_join!(
            self.get_stream(stream_id),
            self.get_stream_epoch(stream_id),
            self.get_mutable_extent(stream_id),
            self.is_epoch_ready(stream_id, expected_epoch),
            self.get_replicas(stream_id, expected_epoch),
        )?;
        let Some(stream) = stream_opt else {
            return Ok(None);
        };
        let (active_extent, has_active_extent) = match mutable_opt {
            Some(ext) => (Some(ext), true),
            None => (
                self.get_latest_extent_at_epoch(stream_id, expected_epoch)
                    .await?,
                false,
            ),
        };
        let has_unflushed_immutable_at_epoch =
            if !has_active_extent && stream.storage_class.uses_s3() {
                self.has_unflushed_immutable_extents_at_epoch(stream_id, expected_epoch)
                    .await?
            } else {
                false
            };
        Ok(Some(super::SealContext {
            stream,
            current_epoch: current_epoch_res,
            active_extent,
            has_active_extent,
            is_epoch_ready: is_ready,
            old_replicas,
            has_unflushed_immutable_at_epoch,
        }))
    }

    /// Compute the durable metadata floor for `(stream_id, expected_epoch)` when
    /// zero replicas can supply in-memory extent state.
    pub async fn get_epoch_durable_floor(
        &self,
        stream_id: StreamId,
        expected_epoch: Epoch,
    ) -> Result<Option<crate::metadata::EpochDurableFloor>, StorageError> {
        let stream_row =
            sqlx::query("SELECT trim_offset, producer_state FROM stream WHERE stream_id = ?")
                .bind(stream_id.0)
                .fetch_optional(&self.pool)
                .await
                .context(DatabaseSnafu {
                    message: "get_epoch_durable_floor (stream)",
                })?;
        let Some(stream_row) = stream_row else {
            return Ok(None);
        };
        let trim_offset = stream_row.get::<u64, _>("trim_offset");
        let producer_state = stream_row
            .get::<Option<Vec<u8>>, _>("producer_state")
            .filter(|v| !v.is_empty())
            .map(bytes::Bytes::from);

        let prior_epoch_floor: u64 = sqlx::query(
            "SELECT MAX(end_offset) AS max_end FROM extent WHERE stream_id = ? AND epoch < ?",
        )
        .bind(stream_id.0)
        .bind(expected_epoch.0 as i32)
        .fetch_one(&self.pool)
        .await
        .context(DatabaseSnafu {
            message: "get_epoch_durable_floor (prior_epoch_floor)",
        })?
        .try_get::<Option<i64>, _>("max_end")
        .ok()
        .flatten()
        .unwrap_or(0)
        .max(0) as u64;

        let rows = sqlx::query(
            "SELECT extent_id, stream_id, start_offset, end_offset, first_timestamp, max_timestamp, state, epoch, s3_key \
             FROM extent \
             WHERE stream_id = ? AND epoch = ? \
             ORDER BY extent_id ASC",
        )
        .bind(stream_id.0)
        .bind(expected_epoch.0 as i32)
        .fetch_all(&self.pool)
        .await
        .context(DatabaseSnafu {
            message: "get_epoch_durable_floor (epoch extents)",
        })?;

        if rows.is_empty() {
            return Ok(None);
        }

        let extents: Vec<super::ExtentRow> = rows.into_iter().map(Self::map_extent_row).collect();
        let lost_unflushed_extents = extents
            .iter()
            .filter(|e| e.state != ExtentState::Flushed)
            .count() as u32;

        let best_flushed = extents
            .iter()
            .filter(|e| e.state == ExtentState::Flushed && e.end_offset > e.start_offset)
            .max_by_key(|e| (e.end_offset, e.extent_id.0));

        if let Some(flushed) = best_flushed {
            let floor_end = flushed.end_offset.max(prior_epoch_floor).max(trim_offset);
            Ok(Some(crate::metadata::EpochDurableFloor {
                sealed_extent_id: flushed.extent_id,
                sealed_start_offset: flushed.start_offset,
                end_offset: floor_end,
                first_timestamp_ms: flushed.first_timestamp_ms,
                max_timestamp_ms: flushed.max_timestamp_ms,
                lost_unflushed_extents,
                producer_state,
            }))
        } else {
            let first = &extents[0];
            let floor_end = first.start_offset.max(prior_epoch_floor).max(trim_offset);
            Ok(Some(crate::metadata::EpochDurableFloor {
                sealed_extent_id: first.extent_id,
                sealed_start_offset: first.start_offset,
                end_offset: floor_end,
                first_timestamp_ms: 0,
                max_timestamp_ms: 0,
                lost_unflushed_extents,
                producer_state,
            }))
        }
    }

    /// Bundled allocator state: runs alive-node, metrics, and primary-count
    /// queries concurrently on the MySQL pool.
    pub async fn get_allocation_snapshot(&self) -> Result<super::AllocationSnapshot, StorageError> {
        let (alive_nodes, node_metrics, primary_counts) = tokio::try_join!(
            self.get_alive_nodes(),
            self.get_all_node_metrics(),
            self.get_primary_counts_by_addr(),
        )?;
        Ok(super::AllocationSnapshot {
            alive_nodes,
            node_metrics,
            primary_counts,
        })
    }
}
