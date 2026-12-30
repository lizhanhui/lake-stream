//! Revision-fenced `NS_WILL = 3` store for immutable MQTT Will bodies and delivery progress.

use std::sync::Arc;

use broker_core::BrokerContext;
use broker_core::errors::{BrokerError, InvalidConfigSnafu};
use broker_kv::{
    Condition, Error as KvError, Key, Mutation, PartitionClient, PartitionKey, RangePartition,
    TableId, UnavailableSnafu, ordered,
};
use bytes::{BufMut, Bytes, BytesMut};
use uuid::Uuid;

use crate::client_hash::client_bucket_key_bytes;
use crate::index_store::NS_INDEX;
use crate::retained::{
    MAX_WAL_FRAME_BYTES, NS_NORMAL, estimate_retained_put_wal_bytes, estimate_single_put_wal_bytes,
    topic_key,
};
use crate::store::NewWill;

use super::record::{
    MAX_PROGRESS_BYTES, WillPair, WillProgress, check_size, decode_body, encode_body, invalid,
    validate_body,
};

#[cfg(test)]
mod tests;

pub const NS_WILL: u16 = 3;

pub fn parse_row_key(row: &[u8]) -> Option<Uuid> {
    let (b'b' | b'p', bytes) = row.split_first()? else {
        return None;
    };
    Uuid::from_slice(bytes).ok().filter(|id| !id.is_nil())
}

fn keys(table: TableId, client: &str, id: Uuid) -> [Key; 2] {
    let partition = client_bucket_key_bytes(client);
    b"bp".map(|kind| {
        let mut row = BytesMut::with_capacity(17);
        row.put_u8(kind);
        row.put_slice(id.as_bytes());
        Key::new(table, NS_WILL, partition.clone(), row.freeze())
    })
}

/// Frame header, revision and receipt are already counted by the first put.
fn two_put_bytes(
    first: &Key,
    len: usize,
    second: &Key,
    second_len: usize,
) -> Result<usize, BrokerError> {
    let row_bytes = 26 + ordered::encode(second)?.len() + 17 + second_len;
    Ok(estimate_single_put_wal_bytes(first, len) + row_bytes)
}

pub struct WillStore {
    // Absent only for a redirect-only listener, which never runs the sweeper.
    kv: Option<PartitionClient>,
    table: TableId,
}

/// Every serving broker needs uninterrupted coverage of retained namespaces (`1`, `2`),
/// Will namespace (`3`), session namespace (`4`), shared-cursor namespace (`5`), and
/// discovery index namespace (`6`) across PS ranges.
pub(crate) fn covers_mqtt_objects<'a>(
    table: TableId,
    ranges: impl IntoIterator<Item = &'a RangePartition>,
) -> bool {
    let mut start = PartitionKey::new(NS_NORMAL, Bytes::new());
    let end = PartitionKey::new(NS_INDEX + 1, Bytes::new());
    for range in ranges {
        if range.table != table || range.upper.as_ref().is_some_and(|hi| hi <= &start) {
            continue;
        }
        if range.lower.as_ref().is_some_and(|lo| lo > &start) {
            return false;
        }
        match &range.upper {
            Some(hi) if hi < &end => start = hi.clone(),
            _ => return true,
        }
    }
    false
}

impl WillStore {
    pub fn new(kv: PartitionClient, table: TableId) -> Arc<Self> {
        Arc::new(Self {
            kv: Some(kv),
            table,
        })
    }

    pub(crate) async fn from_context(ctx: &BrokerContext) -> Result<Arc<Self>, BrokerError> {
        let cfg = &ctx.config;
        let table = TableId(cfg.mqtt_retained_table_id);
        if cfg
            .mqtt_server_reference
            .as_ref()
            .is_some_and(|s| !s.is_empty())
        {
            return Ok(Arc::new(Self { kv: None, table }));
        }
        let kv = ctx.kv.clone().ok_or_else(|| InvalidConfigSnafu {
            message: "serving MQTT requires [partition] or [local_kv] for Wills even when retained messages are disabled",
        }.build())?;
        let covered = if let Some(local) = &cfg.local_kv {
            if ctx
                .registry
                .refresh_now()
                .await?
                .iter()
                .any(|peer| peer.broker_id != ctx.registry.local().broker_id && peer.mqtt_port != 0)
            {
                return InvalidConfigSnafu {
                    message: "[local_kv] is single-broker only; use shared [partition] for MQTT clusters",
                }.fail();
            }
            covers_mqtt_objects(table, [&local.range])
        } else if let Some(partition) = &cfg.partition {
            if partition.managers.cluster != cfg.cluster_id {
                return InvalidConfigSnafu {
                    message: "MQTT and partition cluster IDs differ",
                }
                .fail();
            }
            // Brokers can host each other's ranges and start sequentially.
            // Accept provisional assignments, not unprovisioned ranges. KV
            // writes still require a live route before the lease can change.
            let directory = partition.managers.directory().await?;
            let ranges = directory
                .map
                .tables
                .get(&table.0)
                .into_iter()
                .flatten()
                .filter(|spec| {
                    let id = &spec.range.id.0;
                    directory.map.routes.contains_key(id)
                        || directory.pending.contains_key(id)
                        || directory.transfers.contains_key(id)
                })
                .map(|spec| &spec.range);
            covers_mqtt_objects(table, ranges)
        } else {
            false
        };
        if !covered {
            return InvalidConfigSnafu {
                message: format!(
                    "provision MQTT object table {} covering namespaces {NS_NORMAL}..={NS_INDEX}",
                    table.0
                ),
            }
            .fail();
        }
        Ok(Self::new(kv, table))
    }

    fn client(&self) -> Result<&PartitionClient, BrokerError> {
        self.kv
            .as_ref()
            .ok_or_else(|| UnavailableSnafu.build().into())
    }

    fn stage_batch(
        &self,
        client: &str,
        id: Uuid,
        will: &NewWill,
    ) -> Result<[Mutation; 2], BrokerError> {
        if id.is_nil() {
            return Err(invalid());
        }
        validate_body(client, &will.topic, &will.metadata, &will.payload)?;
        let encoded_metadata = will.metadata.encode();
        let [b, p] = keys(self.table, client, id);
        let body = encode_body(id, will, &encoded_metadata);
        let progress = WillProgress::default().encode(id);
        check_size(
            two_put_bytes(&b, body.len(), &p, progress.len())?,
            MAX_WAL_FRAME_BYTES,
        )?;
        check_size(
            estimate_single_put_wal_bytes(&p, MAX_PROGRESS_BYTES),
            MAX_WAL_FRAME_BYTES,
        )?;
        if will.metadata.retain && !will.payload.is_empty() && will.message_expiry_secs != Some(0) {
            // Retained v1 has a timestamp and two u32 length fields. The
            // absolute expiry in the metadata is added only at publication.
            let expiry = if will.message_expiry_secs.is_some() {
                8
            } else {
                0
            };
            let len = 1 + 8 + 4 + encoded_metadata.len() + expiry + 4 + will.payload.len();
            let key = topic_key(self.table, &will.topic);
            check_size(
                estimate_retained_put_wal_bytes(&key, len),
                MAX_WAL_FRAME_BYTES,
            )?;
        }
        Ok([
            Mutation::put(b, body).when(Condition::Absent),
            Mutation::put(p, progress).when(Condition::Absent),
        ])
    }

    /// Check the complete stage and eventual publication before reserving KV work.
    pub fn validate(&self, client: &str, id: Uuid, will: &NewWill) -> Result<(), BrokerError> {
        self.stage_batch(client, id, will).map(|_| ())
    }

    /// Reuse both the operation ID and original bytes after an ambiguous reply.
    /// A replayed receipt indicates a past commit, not present ownership.
    async fn write(&self, ops: &[Mutation]) -> Result<(u64, bool), KvError> {
        let kv = self.kv.as_ref().ok_or_else(|| UnavailableSnafu.build())?;
        let op_id = Uuid::new_v4();
        match kv.write_batch(op_id, ops).await {
            Err(KvError::UnknownOutcome { .. }) => {
                kv.write_batch(op_id, ops).await.map(|r| (r, true))
            }
            result => result.map(|r| (r, false)),
        }
    }

    /// Caller must hold a committed Staging reservation for this fresh UUID.
    pub async fn stage(&self, client: &str, id: Uuid, will: &NewWill) -> Result<(), BrokerError> {
        let ops = self.stage_batch(client, id, will)?;
        let revision = match self.write(&ops).await {
            Ok((revision, false)) => revision,
            Ok((_, true)) | Err(KvError::Conflict { .. } | KvError::UnknownOutcome { .. }) => {
                let pair = self.load(client, id).await?.ok_or_else(invalid)?;
                if pair.progress != WillProgress::default()
                    || pair.body_revision != pair.progress_revision
                    || pair.body.topic != will.topic
                    || pair.body.metadata != will.metadata
                    || pair.body.payload != will.payload
                    || pair.body.message_expiry_secs != will.message_expiry_secs
                {
                    return Err(invalid());
                }
                pair.body_revision
            }
            Err(e) => return Err(e.into()),
        };
        log::debug!(
            "staged MQTT Will {id} in broker-kv table={} namespace={NS_WILL}: body and Pending progress at revision {revision}",
            self.table.0,
        );
        Ok(())
    }

    pub async fn load(&self, client: &str, id: Uuid) -> Result<Option<WillPair>, BrokerError> {
        let kv = self.client()?;
        let keys = keys(self.table, client, id);
        for attempt in 0..2 {
            let rows = kv.multi_get(&keys).await?;
            let [body, progress]: [_; 2] = rows.try_into().map_err(|_| invalid())?;
            match (body, progress) {
                (None, None) => return Ok(None),
                (Some(b), Some(p)) => {
                    if b.expires_at_ms.is_some()
                        || p.expires_at_ms.is_some()
                        || b.revision == 0
                        || p.revision < b.revision
                    {
                        return Err(invalid());
                    }
                    let body = decode_body(b.value, id, client).ok_or_else(invalid)?;
                    let progress = WillProgress::decode(p.value, id, body.metadata.retain)
                        .ok_or_else(invalid)?;
                    return Ok(Some(WillPair {
                        will_id: id,
                        body,
                        progress,
                        body_revision: b.revision,
                        progress_revision: p.revision,
                    }));
                }
                // multi_get is not a snapshot: recheck a racing cleanup once.
                _ if attempt == 0 => continue,
                _ => return Err(invalid()),
            }
        }
        Err(invalid())
    }

    /// The caller serializes renewals/checkpoints and verifies lease time.
    /// `None` means stop initiating work and reload, never blindly retry.
    pub async fn cas_progress(
        &self,
        client: &str,
        id: Uuid,
        pair: &WillPair,
        next: WillProgress,
    ) -> Result<Option<u64>, BrokerError> {
        if id != pair.will_id
            || pair.body.metadata.publisher_client_id.as_deref() != Some(client)
            || !next.valid(pair.body.metadata.retain)
            || !pair.progress.can_advance_to(next)
        {
            return Err(invalid());
        }
        let [_, key] = keys(self.table, client, id);
        let op =
            Mutation::put(key, next.encode(id)).when(Condition::Revision(pair.progress_revision));
        match self.write(&[op]).await {
            Ok((revision, false)) => Ok(Some(revision)),
            Ok((revision, true)) => Ok(self
                .load(client, id)
                .await?
                .filter(|p| p.progress_revision == revision && p.progress == next)
                .map(|p| p.progress_revision)),
            Err(KvError::Conflict { .. }) => Ok(None),
            Err(e) => Err(e.into()),
        }
    }

    /// Only for Cleanup work or a confirmed orphan. Missing *both* is success
    /// here, never evidence of successful publication.
    pub async fn cleanup(&self, client: &str, id: Uuid) -> Result<(), BrokerError> {
        let Some(pair) = self.load(client, id).await? else {
            return Ok(());
        };
        let [b, p] = keys(self.table, client, id);
        let ops = [
            Mutation::delete(b).when(Condition::Revision(pair.body_revision)),
            Mutation::delete(p).when(Condition::Revision(pair.progress_revision)),
        ];
        match self.write(&ops).await {
            Ok((_, false)) => Ok(()),
            Ok((_, true)) | Err(KvError::Conflict { .. } | KvError::UnknownOutcome { .. }) => {
                if self.load(client, id).await?.is_some() {
                    return Err(invalid());
                }
                Ok(())
            }
            Err(e) => Err(e.into()),
        }
    }
}
