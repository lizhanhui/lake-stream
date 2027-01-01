use broker_core::errors::BrokerError;
use bytes::Bytes;
use partition_client::{Condition, Error as KvError, Mutation, PageLimit, Query, Scan};
use uuid::Uuid;

use super::keys::{gen_row_range, purge_marker_key, session_partition, will_decision_key};
use super::{MAX_PURGE_BATCH_DELETES, MAX_STALE_CURSOR_RESTARTS, SessionStore, corrupt};

impl SessionStore {
    /// Drain all child rows (`b"g" || generation`) for a dead generation, then CAS-delete
    /// `b"x" || generation`. Returns total deleted child rows (or `Ok(0)` if already gone).
    pub async fn purge_generation(
        &self,
        client_id: &str,
        generation: Uuid,
    ) -> Result<u64, BrokerError> {
        Self::validate_client_id(client_id)?;
        let Some((_marker, marker_rev)) = self.get_purge_marker(client_id, generation).await?
        else {
            return Ok(0);
        };
        // Safety invariant: never purge the currently active generation!
        if let Some((root, _)) = self.get_root(client_id).await?
            && root.generation == generation
        {
            return Err(corrupt(
                "PurgeMarker references currently live session generation",
            ));
        }

        let (start, end) = gen_row_range(generation);
        let mut cur_start = start.clone();
        let kv = self.client()?;
        let partition = session_partition(client_id);
        let mut deleted_total = 0u64;
        let mut restarts = 0usize;

        loop {
            let query = Query {
                table: self.table,
                scan: Scan::RowRange {
                    partition: partition.clone(),
                    start: cur_start.clone(),
                    end: end.clone(),
                },
            };
            let page = match kv
                .scan(
                    query,
                    PageLimit {
                        items: MAX_PURGE_BATCH_DELETES,
                        bytes: 1024 * 1024,
                    },
                    None,
                )
                .await
            {
                Ok(p) => p,
                Err(KvError::StaleCursor { .. }) => {
                    restarts += 1;
                    if restarts > MAX_STALE_CURSOR_RESTARTS {
                        return Err(partition_client::StaleCursorSnafu.build().into());
                    }
                    continue;
                }
                Err(e) => return Err(e.into()),
            };
            if page.rows.is_empty() {
                if cur_start > start {
                    // Dead generations receive no new writes, but re-check once from `start`
                    // if a concurrent conflict skipped earlier rows before finishing.
                    cur_start = start.clone();
                    continue;
                }
                break;
            }
            let next_start = page.rows.last().map(|(k, _)| {
                let mut next = Vec::with_capacity(k.row.len() + 1);
                next.extend_from_slice(&k.row);
                next.push(0);
                Bytes::from(next)
            });
            let ops: Vec<Mutation> = page
                .rows
                .into_iter()
                .map(|(k, rec)| Mutation::delete(k).when(Condition::Revision(rec.revision)))
                .collect();
            let count = ops.len() as u64;
            match self.write_with_idempotent_retry(Uuid::new_v4(), &ops).await {
                Ok(_) => {
                    deleted_total += count;
                    if let Some(next) = next_start
                        && next < end
                    {
                        cur_start = next;
                    } else {
                        break;
                    }
                }
                Err(KvError::Conflict { .. }) => {
                    // Concurrent purger already deleted some keys; re-scan from `cur_start`.
                    continue;
                }
                Err(e) => return Err(e.into()),
            }
        }

        let del_marker = [
            Mutation::delete(purge_marker_key(self.table, client_id, generation))
                .when(Condition::Revision(marker_rev)),
        ];
        match self
            .write_with_idempotent_retry(Uuid::new_v4(), &del_marker)
            .await
        {
            Ok(_) | Err(KvError::Conflict { .. }) => Ok(deleted_total),
            Err(e) => Err(e.into()),
        }
    }

    /// Delete a terminal `WillDecision` (`b"w" || will_id`) conditioned on its revision.
    pub async fn delete_will_decision(
        &self,
        client_id: &str,
        will_id: Uuid,
        expected_rev: u64,
    ) -> Result<(), BrokerError> {
        Self::validate_client_id(client_id)?;
        let ops = [
            Mutation::delete(will_decision_key(self.table, client_id, will_id))
                .when(Condition::Revision(expected_rev)),
        ];
        match self.write_with_idempotent_retry(Uuid::new_v4(), &ops).await {
            Ok(_) | Err(KvError::Conflict { .. }) => Ok(()),
            Err(e) => Err(e.into()),
        }
    }
}
