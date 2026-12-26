//! Immutable MQTT Will bodies and revision-fenced delivery progress. SQL decides
//! whether to dispatch or discard a Will; KV never expires it on a timer.

use std::sync::Arc;

use broker_core::BrokerContext;
use broker_core::errors::{BrokerError, InternalSnafu, InvalidConfigSnafu, MessageTooLargeSnafu};
use broker_core::record_batch::MqttRecordMetadata;
use broker_core::routing::validate_concrete_topic;
use broker_kv::{
    Condition, Error as KvError, Key, Mutation, PartitionClient, PartitionKey, RangePartition,
    TableId, UnavailableSnafu, ordered,
};
use bytes::{Buf, BufMut, Bytes, BytesMut};
use uuid::Uuid;

use crate::index_store::NS_INDEX;
use crate::retained::{
    MAX_WAL_FRAME_BYTES, NS_NORMAL, RetainedIntent, estimate_retained_put_wal_bytes,
    estimate_single_put_wal_bytes, topic_key,
};
use crate::store::{MAX_CLIENT_ID_BYTES, MAX_TOPIC_BYTES, NewWill};

pub const NS_WILL: u16 = 3;
const VERSION: u8 = 1;
const MAX_PROGRESS_BYTES: usize = 1 + 16 + 1 + (1 + 16 + 8) + (1 + 8) + (1 + 16 + 8);

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct WillBody {
    pub topic: String,
    pub metadata: MqttRecordMetadata,
    pub payload: Bytes,
    pub message_expiry_secs: Option<u32>,
}

#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
#[repr(u8)]
pub enum WillStep {
    #[default]
    Pending = 0,
    Prepared = 1,
    Routed = 2,
    Done = 3,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct WillClaim {
    pub token: Uuid,
    pub until_ms: u64,
}

#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub struct WillProgress {
    pub step: WillStep,
    pub claim: Option<WillClaim>,
    pub publish_ms: Option<u64>,
    pub retained: Option<RetainedIntent>,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct WillPair {
    will_id: Uuid,
    pub body: WillBody,
    pub progress: WillProgress,
    pub body_revision: u64,
    pub progress_revision: u64,
}

fn invalid() -> BrokerError {
    InternalSnafu {
        message: "invalid MQTT Will KV record or transition",
    }
    .build()
}

fn check_size(actual_bytes: usize, max_bytes: usize) -> Result<(), BrokerError> {
    if actual_bytes > max_bytes {
        return MessageTooLargeSnafu {
            actual_bytes,
            max_bytes,
        }
        .fail();
    }
    Ok(())
}

fn validate_body(
    client: &str,
    topic: &str,
    metadata: &MqttRecordMetadata,
    payload: &Bytes,
) -> Result<(), BrokerError> {
    check_size(client.len(), MAX_CLIENT_ID_BYTES)?;
    check_size(topic.len(), MAX_TOPIC_BYTES)?;
    check_size(payload.len(), u16::MAX.into())?;
    if client.is_empty()
        || client.contains('\0')
        || metadata.publisher_client_id.as_deref() != Some(client)
        || metadata.qos > 2
        || metadata.expiry_at_ms.is_some()
        || metadata.payload_format_indicator.is_some_and(|pfi| pfi > 1)
        || validate_concrete_topic(topic).is_err()
        || metadata
            .response_topic
            .as_ref()
            .is_some_and(|t| validate_concrete_topic(t).is_err())
    {
        return Err(invalid());
    }
    // MqttRecordMetadata::encode would silently truncate these u16 fields.
    for len in [
        metadata.user_properties.len(),
        metadata.response_topic.as_ref().map_or(0, String::len),
        metadata.content_type.as_ref().map_or(0, String::len),
        metadata.correlation_data.as_ref().map_or(0, Bytes::len),
    ] {
        check_size(len, u16::MAX.into())?;
    }
    let mut property_bytes = 0;
    for (key, value) in &metadata.user_properties {
        check_size(key.len().max(value.len()), u16::MAX.into())?;
        property_bytes += 4 + key.len() + value.len();
        check_size(property_bytes, MAX_WAL_FRAME_BYTES)?;
    }
    Ok(())
}

fn header(id: Uuid, capacity: usize) -> BytesMut {
    let mut buf = BytesMut::with_capacity(capacity);
    buf.put_u8(VERSION);
    buf.put_slice(id.as_bytes());
    buf
}

fn encode_body(id: Uuid, will: &NewWill, encoded_metadata: &Bytes) -> Bytes {
    let mut buf = header(
        id,
        30 + will.topic.len() + encoded_metadata.len() + will.payload.len(),
    );
    buf.put_u8(will.message_expiry_secs.is_some().into());
    if let Some(interval) = will.message_expiry_secs {
        buf.put_u32(interval);
    }
    buf.put_u16(will.topic.len() as u16);
    buf.put_slice(will.topic.as_bytes());
    buf.put_u32(encoded_metadata.len() as u32);
    buf.put_slice(encoded_metadata);
    buf.put_u16(will.payload.len() as u16);
    buf.put_slice(&will.payload);
    buf.freeze()
}

fn take_uuid(src: &mut Bytes) -> Option<Uuid> {
    let id = Uuid::from_u128(src.try_get_u128().ok()?);
    (!id.is_nil()).then_some(id)
}

fn decode_body(mut src: Bytes, id: Uuid, client: &str) -> Option<WillBody> {
    if src.len() > MAX_WAL_FRAME_BYTES
        || src.try_get_u8().ok()? != VERSION
        || take_uuid(&mut src)? != id
    {
        return None;
    }
    let message_expiry_secs = match src.try_get_u8().ok()? {
        0 => None,
        1 => Some(src.try_get_u32().ok()?),
        _ => return None,
    };
    let len = src.try_get_u16().ok()? as usize;
    let topic = std::str::from_utf8(src.get(..len)?).ok()?.to_owned();
    src.advance(len);
    let len = src.try_get_u32().ok()? as usize;
    let raw = src.get(..len)?;
    let metadata = MqttRecordMetadata::decode(raw)?;
    // The shared decoder tolerates older versions and trailing bytes. A Will
    // must round-trip exactly so retries cannot change the published properties.
    if metadata.encode() != raw {
        return None;
    }
    src.advance(len);
    if src.try_get_u16().ok()? as usize != src.len() {
        return None;
    }
    validate_body(client, &topic, &metadata, &src).ok()?;
    Some(WillBody {
        topic,
        metadata,
        payload: src,
        message_expiry_secs,
    })
}

impl WillProgress {
    fn valid(&self, retain: bool) -> bool {
        if self
            .claim
            .is_some_and(|c| c.token.is_nil() || c.until_ms == 0)
        {
            return false;
        }
        if self.step == WillStep::Pending {
            return self.publish_ms.is_none() && self.retained.is_none();
        }
        self.claim.is_none() == (self.step == WillStep::Done)
            && self.publish_ms.is_some()
            && self.retained.is_some() == retain
            && self.retained.is_none_or(|intent| {
                !intent.op_id.is_nil() && Some(intent.timestamp_ms) == self.publish_ms
            })
    }

    fn can_advance_to(self, next: Self) -> bool {
        if self.step == WillStep::Done {
            return false;
        }
        if self.step == next.step {
            // Acquisition, renewal or reclamation. The dispatcher checks the
            // lease against database time; reclaim must preserve checkpoints.
            return next.claim.is_some()
                && self.publish_ms == next.publish_ms
                && self.retained == next.retained;
        }
        let Some(owner) = self.claim else {
            return false;
        };
        if next.claim.is_some_and(|c| c.token != owner.token) {
            return false;
        }
        match (self.step, next.step) {
            (WillStep::Pending, WillStep::Prepared) => true,
            (WillStep::Prepared, WillStep::Routed) | (WillStep::Routed, WillStep::Done) => {
                self.publish_ms == next.publish_ms && self.retained == next.retained
            }
            _ => false,
        }
    }

    fn encode(self, id: Uuid) -> Bytes {
        let mut buf = header(id, MAX_PROGRESS_BYTES);
        buf.put_u8(self.step as u8);
        buf.put_u8(self.claim.is_some().into());
        if let Some(claim) = self.claim {
            buf.put_slice(claim.token.as_bytes());
            buf.put_u64(claim.until_ms);
        }
        buf.put_u8(self.publish_ms.is_some().into());
        if let Some(ms) = self.publish_ms {
            buf.put_u64(ms);
        }
        buf.put_u8(self.retained.is_some().into());
        if let Some(intent) = self.retained {
            buf.put_slice(intent.op_id.as_bytes());
            buf.put_u64(intent.observed_rev);
        }
        buf.freeze()
    }

    fn decode(mut src: Bytes, id: Uuid, retain: bool) -> Option<Self> {
        if src.try_get_u8().ok()? != VERSION || take_uuid(&mut src)? != id {
            return None;
        }
        let step = match src.try_get_u8().ok()? {
            0 => WillStep::Pending,
            1 => WillStep::Prepared,
            2 => WillStep::Routed,
            3 => WillStep::Done,
            _ => return None,
        };
        let claim = match src.try_get_u8().ok()? {
            0 => None,
            1 => Some(WillClaim {
                token: take_uuid(&mut src)?,
                until_ms: src.try_get_u64().ok()?,
            }),
            _ => return None,
        };
        let publish_ms = match src.try_get_u8().ok()? {
            0 => None,
            1 => Some(src.try_get_u64().ok()?),
            _ => return None,
        };
        let retained = match src.try_get_u8().ok()? {
            0 => None,
            1 => Some(RetainedIntent {
                op_id: take_uuid(&mut src)?,
                observed_rev: src.try_get_u64().ok()?,
                timestamp_ms: publish_ms?,
            }),
            _ => return None,
        };
        let progress = Self {
            step,
            claim,
            publish_ms,
            retained,
        };
        (src.is_empty() && progress.valid(retain)).then_some(progress)
    }
}

pub fn parse_row_key(row: &[u8]) -> Option<Uuid> {
    let (b'b' | b'p', bytes) = row.split_first()? else {
        return None;
    };
    Uuid::from_slice(bytes).ok().filter(|id| !id.is_nil())
}

fn keys(table: TableId, client: &str, id: Uuid) -> [Key; 2] {
    let partition = Bytes::copy_from_slice(client.as_bytes());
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

    /// Check the complete stage and eventual publication before reserving SQL work.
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

    /// Only for SQL Cleanup or a confirmed orphan. Missing *both* is success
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

#[cfg(test)]
mod tests {
    use super::*;
    use crate::retained::NS_SYSTEM;
    use crate::session_store::NS_SESSION;
    use broker_kv::{Partition, PartitionId};
    use object_store::memory::InMemory;
    use partition_server::PartitionStore;
    use slatedb_wal::slatedb::{Db, config::Settings};
    use std::time::Duration;

    const TABLE: TableId = TableId(19);
    const CLIENT: &str = "Client-一";

    fn range(lower: Option<PartitionKey>, upper: Option<PartitionKey>) -> RangePartition {
        RangePartition {
            id: PartitionId(1),
            table: TABLE,
            lower,
            upper,
        }
    }

    fn will() -> NewWill {
        NewWill {
            delay_secs: u32::MAX,
            message_expiry_secs: Some(0),
            topic: "$status/一".to_owned(),
            payload: Bytes::from_static(b"\xff\0\xff"),
            metadata: MqttRecordMetadata {
                publisher_client_id: Some(CLIENT.into()),
                retain: true,
                qos: 2,
                user_properties: vec![("a".into(), "1".into()), ("a".into(), "2".into())],
                response_topic: Some("r/t".into()),
                content_type: Some("application/test".into()),
                correlation_data: Some(Bytes::from_static(b"\xff\0")),
                ..Default::default()
            },
        }
    }

    async fn open() -> Arc<PartitionStore> {
        let db = Db::builder("will", Arc::new(InMemory::new()))
            .with_settings(Settings {
                compactor_options: None,
                garbage_collector_options: None,
                flush_interval: Some(Duration::from_millis(1)),
                ..Default::default()
            })
            .build()
            .await
            .unwrap();
        Arc::new(
            PartitionStore::from_db(db, range(None, None))
                .await
                .unwrap(),
        )
    }

    #[test]
    fn local_range_must_cover_retained_recovery_even_when_retain_is_disabled() {
        let start = |ns| Some(PartitionKey::new(ns, Bytes::new()));
        let end = start(NS_INDEX + 1);
        let wills_only = range(start(NS_WILL), end.clone());
        let missing_normal = range(start(NS_SYSTEM), end.clone());
        let missing_session = range(start(NS_NORMAL), start(NS_SESSION));
        let missing_index = range(start(NS_NORMAL), start(NS_INDEX));
        let all = range(start(NS_NORMAL), end);
        assert!(!covers_mqtt_objects(TABLE, [&wills_only]));
        assert!(!covers_mqtt_objects(TABLE, [&missing_normal]));
        assert!(!covers_mqtt_objects(TABLE, [&missing_session]));
        assert!(!covers_mqtt_objects(TABLE, [&missing_index]));
        assert!(covers_mqtt_objects(TABLE, [&all]));
    }

    #[test]
    fn split_routes_must_cover_all_topics_and_clients() {
        let cut = PartitionKey::new(NS_WILL, "m");
        let left = range(None, Some(cut.clone()));
        let right = range(Some(cut), None);
        assert!(covers_mqtt_objects(TABLE, [&left, &right]));
        assert!(!covers_mqtt_objects(TableId(1), [&left, &right]));
        assert!(!covers_mqtt_objects(TABLE, [&left]));
        assert!(!covers_mqtt_objects(TABLE, [&right]));
        assert!(!covers_mqtt_objects(
            TABLE,
            [&left, &range(Some(PartitionKey::new(NS_WILL, "n")), None)]
        ));
        let system = PartitionKey::new(NS_SYSTEM, Bytes::new());
        let will = PartitionKey::new(NS_WILL, Bytes::new());
        let normal = range(None, Some(system.clone()));
        let system_topics = range(Some(system), Some(will.clone()));
        let wills = range(Some(will), None);
        assert!(covers_mqtt_objects(
            TABLE,
            [&normal, &system_topics, &wills]
        ));
        assert!(!covers_mqtt_objects(TABLE, [&normal, &wills]));
        assert!(!covers_mqtt_objects(TABLE, [&system_topics, &wills]));
    }

    #[test]
    fn codecs_reject_truncation_mismatched_keys_and_invalid_state() {
        let id = Uuid::new_v4();
        let [b, p] = keys(TABLE, CLIENT, id);
        assert!(b.same_group(&p));
        assert_eq!(b.partition.key, CLIENT.as_bytes());
        assert_eq!(parse_row_key(&b.row), Some(id));
        assert_eq!(parse_row_key(&p.row), Some(id));
        assert_eq!(parse_row_key(&p.row[1..]), None);
        let mut w = will();
        for size in [0, u16::MAX as usize] {
            w.payload = Bytes::from(vec![0xff; size]);
            let raw = encode_body(id, &w, &w.metadata.encode());
            let body = decode_body(raw.clone(), id, CLIENT).unwrap();
            assert_eq!(body.payload, w.payload);
            assert_eq!(body.metadata, w.metadata);
            assert_eq!(body.message_expiry_secs, Some(0));
            assert!(decode_body(raw.clone(), id, "client-一").is_none());
            assert!(decode_body(raw.clone(), Uuid::new_v4(), CLIENT).is_none());
            assert!(decode_body(raw.slice(..raw.len() - 1), id, CLIENT).is_none());
            let mut bad = raw.to_vec();
            bad[0] = 2;
            assert!(decode_body(bad.into(), id, CLIENT).is_none());
        }
        let prepared = WillProgress {
            step: WillStep::Prepared,
            claim: Some(WillClaim {
                token: Uuid::new_v4(),
                until_ms: 900,
            }),
            publish_ms: Some(123),
            retained: Some(RetainedIntent {
                op_id: Uuid::new_v4(),
                timestamp_ms: 123,
                observed_rev: 9,
            }),
        };
        let raw = prepared.encode(id);
        assert_eq!(raw.len(), MAX_PROGRESS_BYTES);
        assert_eq!(WillProgress::decode(raw.clone(), id, true), Some(prepared));
        for end in 0..raw.len() {
            assert!(WillProgress::decode(raw.slice(..end), id, true).is_none());
        }
        assert!(WillProgress::decode(raw, id, false).is_none());
        assert!(!prepared.can_advance_to(WillProgress {
            publish_ms: Some(124),
            ..prepared
        }));
        assert!(!prepared.can_advance_to(WillProgress {
            step: WillStep::Done,
            claim: None,
            ..prepared
        }));
    }

    #[test]
    fn admission_rejects_truncating_metadata_and_wrong_publisher() {
        let store = WillStore {
            kv: None,
            table: TABLE,
        };
        let id = Uuid::new_v4();
        let mut w = will();
        assert!(store.validate("other", id, &w).is_err());
        w.metadata.user_properties = vec![Default::default(); 65536];
        assert!(matches!(
            store.validate(CLIENT, id, &w),
            Err(BrokerError::MessageTooLarge { .. })
        ));
        w.metadata.user_properties = vec![(String::new(), "a".repeat(65536))];
        assert!(store.validate(CLIENT, id, &w).is_err());
        w.metadata.user_properties.clear();
        w.metadata.expiry_at_ms = Some(12);
        assert!(store.validate(CLIENT, id, &w).is_err());
    }

    #[tokio::test]
    async fn two_row_budget_matches_partition_server_including_zero_escapes() {
        let db = open().await;
        let [b, p] = keys(TABLE, "a\0b", Uuid::new_v4());
        let size = MAX_WAL_FRAME_BYTES - two_put_bytes(&b, 0, &p, 21).unwrap();
        let batch = |size| {
            [
                Mutation::put(b.clone(), vec![0; size]).when(Condition::Absent),
                Mutation::put(p.clone(), vec![0; 21]).when(Condition::Absent),
            ]
        };
        assert!(matches!(
            db.write_batch(Uuid::new_v4(), &batch(size + 1)).await,
            Err(KvError::Invalid { .. })
        ));
        db.write_batch(Uuid::new_v4(), &batch(size)).await.unwrap();
        db.close().await.unwrap();
    }

    #[test]
    fn admission_checks_larger_retained_group_including_absolute_expiry() {
        let store = WillStore {
            kv: None,
            table: TABLE,
        };
        let mut w = will();
        w.topic = "a".repeat(MAX_TOPIC_BYTES);
        w.message_expiry_secs = Some(1);
        w.metadata.user_properties = vec![(String::new(), "a".repeat(65_000)); 16];
        w.metadata.user_properties.push(Default::default());
        let key = topic_key(TABLE, &w.topic);
        let guard = Key {
            row: Bytes::from_static(b"v"),
            ..key.clone()
        };
        let overhead = two_put_bytes(
            &key,
            17 + 8 + w.metadata.encode().len() + w.payload.len(),
            &guard,
            1,
        )
        .unwrap();
        w.metadata.user_properties.last_mut().unwrap().1 =
            "a".repeat(MAX_WAL_FRAME_BYTES - overhead);
        let id = Uuid::new_v4();
        store.validate(CLIENT, id, &w).unwrap();
        w.metadata.user_properties.last_mut().unwrap().1.push('a');
        assert!(matches!(
            store.validate(CLIENT, id, &w),
            Err(BrokerError::MessageTooLarge { .. })
        ));
        w.metadata.retain = false;
        store.validate(CLIENT, id, &w).unwrap();
    }

    #[tokio::test]
    async fn lost_stage_claim_and_cleanup_replies_replay_identical_requests() {
        use broker_kv::{Cursor, Page, PageLimit, Query, Record, UnknownOutcomeSnafu};
        use std::sync::Mutex;

        struct LoseFirstReply {
            db: Arc<PartitionStore>,
            pending: Mutex<Option<Uuid>>,
        }

        #[async_trait::async_trait]
        impl Partition for LoseFirstReply {
            async fn get(&self, key: &Key) -> broker_kv::Result<Option<Record>> {
                self.db.get(key).await
            }
            async fn multi_get(&self, keys: &[Key]) -> broker_kv::Result<Vec<Option<Record>>> {
                self.db.multi_get(keys).await
            }
            async fn scan(
                &self,
                query: Query,
                limit: PageLimit,
                cursor: Option<Cursor>,
            ) -> broker_kv::Result<Page> {
                self.db.scan(query, limit, cursor).await
            }
            async fn write_batch(&self, id: Uuid, ops: &[Mutation]) -> broker_kv::Result<u64> {
                let rev = self.db.write_batch(id, ops).await?;
                let mut pending = self.pending.lock().unwrap();
                if let Some(original) = pending.take() {
                    assert_eq!(original, id);
                    return Ok(rev);
                }
                *pending = Some(id);
                UnknownOutcomeSnafu.fail()
            }
        }

        let db = open().await;
        let client = PartitionClient::local(Arc::new(LoseFirstReply {
            db: db.clone(),
            pending: Mutex::default(),
        }));
        let store = WillStore::new(client, TABLE);
        let id = Uuid::new_v4();
        store.stage(CLIENT, id, &will()).await.unwrap();
        let pair = store.load(CLIENT, id).await.unwrap().unwrap();
        let next = WillProgress {
            claim: Some(WillClaim {
                token: Uuid::new_v4(),
                until_ms: 123,
            }),
            ..pair.progress
        };
        assert!(
            store
                .cas_progress(CLIENT, id, &pair, next)
                .await
                .unwrap()
                .is_some()
        );
        store.cleanup(CLIENT, id).await.unwrap();
        assert!(store.load(CLIENT, id).await.unwrap().is_none());
        assert_eq!(db.metrics_snapshot().idempotent_replays_total, 3);
        db.close().await.unwrap();
    }

    #[tokio::test]
    async fn receipts_cas_and_cleanup_preserve_other_generations() {
        let db = open().await;
        let store = WillStore::new(PartitionClient::local(db.clone()), TABLE);
        let (id, other) = (Uuid::new_v4(), Uuid::new_v4());
        let mut w = will();
        let batch = store.stage_batch(CLIENT, id, &w).unwrap();
        let op = Uuid::new_v4();
        let rev = db.write_batch(op, &batch).await.unwrap();
        assert_eq!(rev, db.write_batch(op, &batch).await.unwrap());
        assert!(matches!(
            db.write_batch(op, &batch[..1]).await,
            Err(KvError::RequestMismatch { .. })
        ));
        store.stage(CLIENT, id, &w).await.unwrap();
        w.payload = Bytes::new();
        assert!(store.stage(CLIENT, id, &w).await.is_err());
        store.stage(CLIENT, other, &w).await.unwrap();
        let pair = store.load(CLIENT, id).await.unwrap().unwrap();
        assert_eq!(pair.body_revision, rev);
        assert_eq!(pair.progress_revision, rev);
        let claim = WillProgress {
            claim: Some(WillClaim {
                token: Uuid::new_v4(),
                until_ms: 99,
            }),
            ..pair.progress
        };
        let revision = store
            .cas_progress(CLIENT, id, &pair, claim)
            .await
            .unwrap()
            .unwrap();
        assert!(
            store
                .cas_progress(CLIENT, id, &pair, claim)
                .await
                .unwrap()
                .is_none()
        );
        let claimed = store.load(CLIENT, id).await.unwrap().unwrap();
        assert_eq!(claimed.body_revision, rev);
        assert_eq!(claimed.progress_revision, revision);
        assert_eq!(claimed.progress, claim);
        store.cleanup(CLIENT, id).await.unwrap();
        store.cleanup(CLIENT, id).await.unwrap();
        assert!(store.load(CLIENT, id).await.unwrap().is_none());
        assert!(store.load(CLIENT, other).await.unwrap().is_some());
        let [b, p] = keys(TABLE, CLIENT, other);
        db.delete(Uuid::new_v4(), b).await.unwrap();
        assert!(store.cleanup(CLIENT, other).await.is_err());
        assert!(db.get(&p).await.unwrap().is_some());
        db.close().await.unwrap();
    }
}
