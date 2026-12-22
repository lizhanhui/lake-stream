use super::MySqlMetadataBackend;
use crate::metadata::schedule::{CommitGuard, Fence, Intent, invalid};
use common::errors::StorageError;
use sqlx::{MySql, Row, Transaction};

impl MySqlMetadataBackend {
    pub(crate) async fn schedule_state(
        &self,
        leader: &str,
    ) -> Result<(u64, Option<Intent>), StorageError> {
        let row = sqlx::query(
            "SELECT generation, schedule_intent FROM stream_manager_leadership \
             WHERE id=1 AND node_id=? AND lease_until>NOW(3)",
        )
        .bind(leader)
        .fetch_one(&self.pool)
        .await
        .map_err(invalid)?;
        let raw: Option<Vec<u8>> = row.try_get("schedule_intent").map_err(invalid)?;
        Ok((
            row.try_get("generation").map_err(invalid)?,
            raw.as_deref().map(serde_json::from_slice).transpose().map_err(invalid)?,
        ))
    }

    pub(crate) async fn set_schedule_intent(
        &self,
        f: &Fence,
        clear: bool,
    ) -> Result<bool, StorageError> {
        let mut tx = self.pool.begin().await.map_err(invalid)?;
        let row = sqlx::query("SELECT epoch FROM stream WHERE stream_id=? FOR UPDATE")
            .bind(f.intent.stream)
            .fetch_optional(&mut *tx)
            .await
            .map_err(invalid)?;
        let epoch = row.map(|r| r.get::<i32, _>("epoch") as u32);
        if (!clear && epoch != Some(f.intent.epoch)) || (clear && epoch == Some(f.intent.epoch)) {
            return Ok(false);
        }
        // Null-safe CAS: claim only an empty slot, clear only this exact intent.
        let bytes = serde_json::to_vec(&f.intent).map_err(invalid)?;
        let result = sqlx::query(
            "UPDATE stream_manager_leadership SET schedule_intent=? \
             WHERE id=1 AND node_id=? AND generation=? AND lease_until>NOW(3) \
             AND schedule_intent <=> ?",
        )
        .bind((!clear).then_some(&bytes))
        .bind(&f.leader)
        .bind(f.generation)
        .bind(clear.then_some(&bytes))
        .execute(&mut *tx).await.map_err(invalid)?;
        tx.commit().await.map_err(invalid)?;
        Ok(result.rows_affected() == 1)
    }
}

pub(super) async fn validate_commit(
    tx: &mut Transaction<'_, MySql>,
    g: &CommitGuard,
) -> Result<(), StorageError> {
    for member in &g.members {
        sqlx::query(
            "SELECT node_id FROM node WHERE node_id=? AND addr=? AND incarnation_id=? \
             AND state=1 AND TIMESTAMPDIFF(MICROSECOND,last_heartbeat,NOW(3)) \
             <= heartbeat_interval_ms * 1500 FOR UPDATE",
        )
        .bind(&member.id).bind(&member.addr).bind(member.incarnation)
        .fetch_one(&mut **tx).await.map_err(invalid)?;
    }
    let f = &g.fence;
    sqlx::query(
        "SELECT id FROM stream_manager_leadership WHERE id=1 AND node_id=? \
         AND generation=? AND lease_until>NOW(3) AND schedule_intent=? FOR UPDATE",
    )
    .bind(&f.leader).bind(f.generation)
    .bind(serde_json::to_vec(&f.intent).map_err(invalid)?)
    .fetch_one(&mut **tx).await.map_err(invalid)?;
    Ok(())
}
