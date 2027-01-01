use std::collections::HashMap;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use async_trait::async_trait;
use bytes::Bytes;
use client::ClusterClient;
use common::errors::StorageError;
use common::types::{
    ENTRY_HEADER_SIZE, ExtentInfo, ExtentPolicy, ExtentState, Offset, StorageClass, StreamId,
    StreamRecord, TimestampType,
};
use futures_util::future::try_join_all;
use serde::{Deserialize, Serialize};
use serde_json::Value;
use sha2::{Digest, Sha256};
use tokio::time::{sleep, timeout};
use uuid::Uuid;

use crate::{Error, Result};

// CBOR stores UTF-8 without JSON escaping. Leave room for base64 attribute
// expansion and the envelope while staying under a 2 MiB journal batch.
const MAX_RECORD_BYTES: usize = 1536 * 1024;
const IO_TIMEOUT: Duration = Duration::from_secs(10);
const VERSION: u8 = 1;

#[async_trait]
pub(crate) trait PayloadLog: Send + Sync {
    async fn provision(
        &self,
        name: &str,
        queue: Uuid,
        operation: Uuid,
        bound: Option<u64>,
    ) -> Result<u64>;
    async fn append(
        &self,
        stream: u64,
        queue: Uuid,
        generation: u64,
        id: Uuid,
        data: &Value,
    ) -> Result<Pointer>;
    async fn append_batch(
        &self,
        stream: u64,
        queue: Uuid,
        generation: u64,
        items: &[(Uuid, &Value)],
    ) -> Result<Vec<Pointer>> {
        let mut out = Vec::with_capacity(items.len());
        for &(id, data) in items {
            out.push(self.append(stream, queue, generation, id, data).await?);
        }
        Ok(out)
    }
    async fn read(
        &self,
        stream: u64,
        queue: Uuid,
        generation: u64,
        id: Uuid,
        pointer: &Pointer,
    ) -> Result<Value>;
    async fn read_batch(
        &self,
        stream: u64,
        queue: Uuid,
        generation: u64,
        items: &[(Uuid, &Pointer)],
    ) -> Result<Vec<Value>> {
        try_join_all(
            items
                .iter()
                .map(|&(id, pointer)| self.read(stream, queue, generation, id, pointer)),
        )
        .await
    }
    async fn verify(&self, name: &str, stream: u64) -> Result<()>;
    async fn reclaim(&self, name: &str, stream: u64) -> Result<()>;
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub(crate) struct Pointer {
    stream: u64,
    pub(crate) offset: u64,
    span: u32,
    pub(crate) timestamp_ms: u64,
    pub(crate) length: usize,
    digest: [u8; 32],
}

#[derive(Serialize, Deserialize)]
struct Message<T> {
    version: u8,
    queue: Uuid,
    generation: u64,
    id: Uuid,
    data: T,
}

fn encode(queue: Uuid, generation: u64, id: Uuid, data: &Value) -> Result<Bytes> {
    let message = Message {
        version: VERSION,
        queue,
        generation,
        id,
        data,
    };
    let mut payload = Vec::new();
    ciborium::into_writer(&message, &mut payload).map_err(|_| Error::InternalFailure)?;
    if payload.len() > MAX_RECORD_BYTES {
        return Err(Error::InvalidParameterValue);
    }
    Ok(payload.into())
}

impl Pointer {
    pub(crate) fn new(stream: u64, offset: u64, timestamp_ms: u64, payload: &[u8]) -> Self {
        Self {
            stream,
            offset,
            span: 1,
            timestamp_ms,
            length: payload.len(),
            digest: Sha256::digest(payload).into(),
        }
    }

    fn decode(
        &self,
        stream: u64,
        queue: Uuid,
        generation: u64,
        id: Uuid,
        record: &StreamRecord,
    ) -> Result<Value> {
        if self.stream != stream
            || self.span != 1
            || self.timestamp_ms != record.timestamp_ms
            || self.length != record.payload.len()
            || self.length > MAX_RECORD_BYTES
            || self.digest != <[u8; 32]>::from(Sha256::digest(&record.payload))
        {
            return Err(Error::ServiceUnavailable);
        }
        let mut bytes = record.payload.as_ref();
        let message: Message<Value> =
            ciborium::from_reader(&mut bytes).map_err(|_| Error::ServiceUnavailable)?;
        if !bytes.is_empty()
            || message.version != VERSION
            || message.queue != queue
            || message.generation != generation
            || message.id != id
        {
            return Err(Error::ServiceUnavailable);
        }
        Ok(message.data)
    }
}

fn stream_id(stream: u64) -> Result<StreamId> {
    let id = u32::try_from(stream).map_err(|_| Error::ServiceUnavailable)?;
    if id == 0 {
        return Err(Error::ServiceUnavailable);
    }
    Ok(StreamId(id))
}

pub(super) fn private_queue(name: &str) -> Result<Uuid> {
    let path = name
        .strip_prefix("sqs/v1/")
        .and_then(|p| p.strip_suffix("/0"))
        .ok_or(Error::ServiceUnavailable)?;
    let (cluster, raw) = path.split_once('/').ok_or(Error::ServiceUnavailable)?;
    let queue = Uuid::parse_str(raw).map_err(|_| Error::ServiceUnavailable)?;
    if cluster.len() != 64
        || !cluster.bytes().all(|b| b.is_ascii_hexdigit())
        || queue.to_string() != raw
    {
        return Err(Error::ServiceUnavailable);
    }
    Ok(queue)
}

fn marker(queue: Uuid, operation: Uuid) -> Bytes {
    Bytes::from(format!("sqs/v1/marker/{queue}/{operation}"))
}

pub(crate) fn marker_digest(queue: Uuid, operation: Uuid) -> [u8; 32] {
    Sha256::digest(marker(queue, operation)).into()
}

fn committed_end(
    state: ExtentState,
    sealed_end: u64,
    hwm: u64,
    active_primary: bool,
) -> Result<u64> {
    match state {
        ExtentState::Mutable if active_primary => Ok(hwm),
        ExtentState::Immutable | ExtentState::Flushed => Ok(sealed_end),
        _ => Err(Error::ServiceUnavailable),
    }
}

fn valid_position(requested: u64, base: u64, span: u32, committed_end: u64) -> bool {
    base == requested && span == 1 && base < committed_end
}

/// Only an empty active primary at the origin authorizes a marker write.
/// Missing data, including a trimmed marker, is never evidence of emptiness.
async fn read_one_from_extent(
    client: &ClusterClient,
    stream: StreamId,
    extent: &ExtentInfo,
    offset: u64,
    length: usize,
) -> Result<Option<StreamRecord>> {
    if extent.start_offset > offset || length > MAX_RECORD_BYTES {
        return Err(Error::ServiceUnavailable);
    }
    let max_bytes = (length + ENTRY_HEADER_SIZE) as u32;
    let (mut records, hwm, _, primary) = client
        .read_extent_bounded(stream, extent, Offset(offset), 1, max_bytes)
        .await
        .map_err(|_| Error::ServiceUnavailable)?;
    let end = committed_end(extent.state, extent.end_offset, hwm.0, primary)?;
    match records.pop() {
        Some(r)
            if valid_position(offset, r.offset.0, r.offset_span, end)
                && r.payload.len() == length =>
        {
            Ok(Some(r))
        }
        None if offset == 0 && end == 0 && extent.state == ExtentState::Mutable => Ok(None),
        _ => Err(Error::ServiceUnavailable),
    }
}

async fn read_one(
    client: &ClusterClient,
    stream: StreamId,
    offset: u64,
    length: usize,
) -> Result<Option<StreamRecord>> {
    let extent = client
        .seek_extent(stream, Offset(offset))
        .await
        .map_err(|_| Error::ServiceUnavailable)?;
    read_one_from_extent(client, stream, &extent, offset, length).await
}

async fn verify_marker(client: &ClusterClient, stream: StreamId, expected: Bytes) -> Result<()> {
    client
        .wait_stream_ready(stream, IO_TIMEOUT)
        .await
        .map_err(|_| Error::ServiceUnavailable)?;
    let mut first = read_one(client, stream, 0, expected.len()).await?;
    if first.is_none() {
        // Another helper or a replay can win offset zero. Only the bytes at
        // zero authorize publication, not the offset of our own append.
        client
            .append_entry(stream, expected.clone(), 1, 0)
            .await
            .map_err(|_| Error::ServiceUnavailable)?;
        first = read_one(client, stream, 0, expected.len()).await?;
    }
    if first.is_some_and(|r| r.payload == expected) {
        Ok(())
    } else {
        log::error!("SQS private stream marker mismatch; refusing binding");
        Err(Error::ServiceUnavailable)
    }
}

async fn create_or_resolve(
    client: &ClusterClient,
    name: &str,
    storage_class: StorageClass,
) -> Result<u64> {
    let created = client
        .create_stream(
            name,
            3,
            storage_class,
            TimestampType::LogAppendTime,
            ExtentPolicy::default(),
        )
        .await;
    let id = match created {
        Ok(id) => id,
        Err(
            StorageError::StreamAlreadyExists { .. }
            | StorageError::Network { .. }
            | StorageError::Io { .. },
        ) => client
            .describe_stream_by_name(name)
            .await
            .map_err(|_| Error::ServiceUnavailable)?,
        Err(_) => return Err(Error::ServiceUnavailable),
    };
    let stream = u64::from(id.0);
    stream_id(stream)?;
    Ok(stream)
}

async fn binding_exists(client: &ClusterClient, name: &str, stream: StreamId) -> Result<bool> {
    match client.describe_stream_by_name(name).await {
        Ok(id) if id == stream => Ok(true),
        Ok(_) => {
            log::error!("SQS private stream ID mismatch; refusing operation");
            Err(Error::ServiceUnavailable)
        }
        Err(StorageError::UnknownStream { .. }) => match client.describe_stream(stream, 1).await {
            Err(StorageError::UnknownStream { .. }) => Ok(false),
            _ => Err(Error::ServiceUnavailable),
        },
        Err(_) => Err(Error::ServiceUnavailable),
    }
}

#[async_trait]
impl PayloadLog for ClusterClient {
    async fn provision(
        &self,
        name: &str,
        queue: Uuid,
        operation: Uuid,
        bound: Option<u64>,
    ) -> Result<u64> {
        if private_queue(name)? != queue {
            return Err(Error::ServiceUnavailable);
        }
        let Some(bound) = bound else {
            // Stop for the directory CAS before initializing any stream.
            return create_or_resolve(self, name, StorageClass::JournalS3).await;
        };
        let stream = stream_id(bound)?;
        if !binding_exists(self, name, stream).await? {
            return Err(Error::ServiceUnavailable);
        }
        timeout(
            IO_TIMEOUT,
            verify_marker(self, stream, marker(queue, operation)),
        )
        .await
        .map_err(|_| Error::ServiceUnavailable)??;
        Ok(bound)
    }

    async fn append(
        &self,
        stream: u64,
        queue: Uuid,
        generation: u64,
        id: Uuid,
        data: &Value,
    ) -> Result<Pointer> {
        let payload = encode(queue, generation, id, data)?;
        let append = self.append_entry(stream_id(stream)?, payload.clone(), 1, 0);
        let result = timeout(IO_TIMEOUT, append)
            .await
            .map_err(|_| Error::ServiceUnavailable)?
            .map_err(|_| Error::ServiceUnavailable)?;
        if result.offset_span != 1 || result.offset.0 == 0 || result.offset.0 < result.trim_offset {
            return Err(Error::ServiceUnavailable);
        }
        Ok(Pointer::new(
            stream,
            result.offset.0,
            result.timestamp_ms,
            &payload,
        ))
    }

    async fn append_batch(
        &self,
        stream: u64,
        queue: Uuid,
        generation: u64,
        items: &[(Uuid, &Value)],
    ) -> Result<Vec<Pointer>> {
        if items.is_empty() {
            return Ok(Vec::new());
        }
        if items.len() == 1 {
            let (id, data) = items[0];
            return Ok(vec![
                PayloadLog::append(self, stream, queue, generation, id, data).await?,
            ]);
        }
        let target = stream_id(stream)?;
        let mut encoded = Vec::with_capacity(items.len());
        for &(id, data) in items {
            encoded.push(encode(queue, generation, id, data)?);
        }
        let mut out = Vec::with_capacity(encoded.len());
        let mut start = 0;
        while start < encoded.len() {
            let mut end = start;
            let mut batch_bytes = 0usize;
            while end < encoded.len() {
                let next_bytes = encoded[end].len() + ENTRY_HEADER_SIZE;
                if end > start && batch_bytes + next_bytes > MAX_RECORD_BYTES {
                    break;
                }
                batch_bytes += next_bytes;
                end += 1;
            }
            let slice = &encoded[start..end];
            let result = timeout(IO_TIMEOUT, self.append_batch(target, slice))
                .await
                .map_err(|_| Error::ServiceUnavailable)?
                .map_err(|_| Error::ServiceUnavailable)?;
            if result.entry_count as usize != slice.len()
                || result.offset_span != result.entry_count
                || result.base_offset.0 == 0
                || result.base_offset.0 < result.trim_offset
            {
                return Err(Error::ServiceUnavailable);
            }
            for (i, payload) in slice.iter().enumerate() {
                out.push(Pointer::new(
                    stream,
                    result.base_offset.0 + i as u64,
                    result.timestamp_ms,
                    payload,
                ));
            }
            start = end;
        }
        Ok(out)
    }

    async fn read(
        &self,
        stream: u64,
        queue: Uuid,
        generation: u64,
        id: Uuid,
        pointer: &Pointer,
    ) -> Result<Value> {
        let target = stream_id(stream)?;
        if pointer.stream != stream
            || pointer.offset == 0
            || pointer.span != 1
            || pointer.length > MAX_RECORD_BYTES
        {
            return Err(Error::ServiceUnavailable);
        }
        // Every retry seeks again through SM, including after an EN rollover.
        let read = async {
            for delay_ms in [0, 5, 20] {
                if delay_ms != 0 {
                    sleep(Duration::from_millis(delay_ms)).await;
                }
                if let Ok(Some(record)) =
                    read_one(self, target, pointer.offset, pointer.length).await
                    && let Ok(data) = pointer.decode(stream, queue, generation, id, &record)
                {
                    return Some(data);
                }
            }
            None
        };
        if let Ok(Some(data)) = timeout(IO_TIMEOUT, read).await {
            return Ok(data);
        }
        log::error!(
            "SQS live payload missing or unverifiable after bounded reads; refusing delivery"
        );
        Err(Error::ServiceUnavailable)
    }

    async fn verify(&self, name: &str, stream: u64) -> Result<()> {
        private_queue(name)?;
        if binding_exists(self, name, stream_id(stream)?).await? {
            Ok(())
        } else {
            Err(Error::ServiceUnavailable)
        }
    }
    async fn reclaim(&self, name: &str, stream: u64) -> Result<()> {
        private_queue(name)?;
        let old = stream_id(stream)?;
        if !binding_exists(self, name, old).await? {
            return Ok(());
        }
        if self.delete_stream(old).await.is_err() && binding_exists(self, name, old).await? {
            return Err(Error::ServiceUnavailable);
        }
        Ok(())
    }
}

const MAX_CACHED_STREAMS: usize = 4096;
const MAX_CACHED_EXTENTS_PER_STREAM: usize = 8;
const MAX_READ_BATCH_WIRE_BYTES: usize = 4 * 1024 * 1024;

/// Partition a slice of `(id, Pointer)` items into contiguous stride-1 offset runs
/// bounded by `MAX_READ_BATCH_WIRE_BYTES` so batch-sent messages can be fetched in
/// one `read_extent_bounded` ExtentNode RPC instead of `N` individual reads.
fn contiguous_offset_runs(items: &[(Uuid, &Pointer)]) -> Vec<(usize, usize, usize)> {
    let mut runs = Vec::new();
    let mut start = 0usize;
    while start < items.len() {
        let mut end = start + 1;
        let mut wire_bytes = items[start].1.length.saturating_add(ENTRY_HEADER_SIZE);
        while end < items.len() {
            let prev = items[end - 1].1;
            let cur = items[end].1;
            let next_wire = cur.length.saturating_add(ENTRY_HEADER_SIZE);
            if cur.offset == prev.offset.saturating_add(1)
                && wire_bytes.saturating_add(next_wire) <= MAX_READ_BATCH_WIRE_BYTES
            {
                wire_bytes += next_wire;
                end += 1;
            } else {
                break;
            }
        }
        runs.push((start, end, wire_bytes));
        start = end;
    }
    runs
}

/// Wraps [`ClusterClient`] with a bounded per-stream [`ExtentInfo`] cache so steady-state
/// SQS payload reads avoid an SM `seek_extent` RPC per message. Any read miss, rollover,
/// or EN failure evicts the cached entry and falls back to fresh SM seeking.
pub(crate) struct CachedPayloadLog {
    inner: Arc<ClusterClient>,
    storage_class: StorageClass,
    extents: Mutex<HashMap<StreamId, Vec<ExtentInfo>>>,
}

impl CachedPayloadLog {
    pub(crate) fn new(inner: Arc<ClusterClient>, storage_class: StorageClass) -> Self {
        Self {
            inner,
            storage_class,
            extents: Mutex::default(),
        }
    }

    fn lookup(&self, stream: StreamId, offset: u64) -> Option<ExtentInfo> {
        let map = self.extents.lock().unwrap();
        let list = map.get(&stream)?;
        list.iter()
            .rev()
            .find(|e| {
                e.start_offset <= offset
                    && (e.state == ExtentState::Mutable || offset < e.end_offset)
            })
            .cloned()
    }

    fn insert(&self, stream: StreamId, extent: ExtentInfo) {
        let mut map = self.extents.lock().unwrap();
        if map.len() >= MAX_CACHED_STREAMS && !map.contains_key(&stream) {
            map.clear();
        }
        let list = map.entry(stream).or_default();
        if let Some(slot) = list.iter_mut().find(|e| e.extent_id == extent.extent_id) {
            *slot = extent;
        } else {
            if list.len() >= MAX_CACHED_EXTENTS_PER_STREAM {
                list.remove(0);
            }
            list.push(extent);
        }
    }

    fn evict_extent(&self, stream: StreamId, extent_id: u32) {
        let mut map = self.extents.lock().unwrap();
        if let Some(list) = map.get_mut(&stream) {
            list.retain(|e| e.extent_id != extent_id);
        }
    }

    fn evict_stream(&self, stream: StreamId) {
        self.extents.lock().unwrap().remove(&stream);
    }
}

#[async_trait]
impl PayloadLog for CachedPayloadLog {
    async fn provision(
        &self,
        name: &str,
        queue: Uuid,
        operation: Uuid,
        bound: Option<u64>,
    ) -> Result<u64> {
        if private_queue(name)? != queue {
            return Err(Error::ServiceUnavailable);
        }
        let Some(bound) = bound else {
            return create_or_resolve(&self.inner, name, self.storage_class).await;
        };
        self.inner
            .provision(name, queue, operation, Some(bound))
            .await
    }

    async fn append(
        &self,
        stream: u64,
        queue: Uuid,
        generation: u64,
        id: Uuid,
        data: &Value,
    ) -> Result<Pointer> {
        PayloadLog::append(self.inner.as_ref(), stream, queue, generation, id, data).await
    }

    async fn append_batch(
        &self,
        stream: u64,
        queue: Uuid,
        generation: u64,
        items: &[(Uuid, &Value)],
    ) -> Result<Vec<Pointer>> {
        PayloadLog::append_batch(self.inner.as_ref(), stream, queue, generation, items).await
    }

    async fn read(
        &self,
        stream: u64,
        queue: Uuid,
        generation: u64,
        id: Uuid,
        pointer: &Pointer,
    ) -> Result<Value> {
        let target = stream_id(stream)?;
        if pointer.stream != stream
            || pointer.offset == 0
            || pointer.span != 1
            || pointer.length > MAX_RECORD_BYTES
        {
            return Err(Error::ServiceUnavailable);
        }
        // Fast path: reuse cached ExtentInfo directly against EN (0 SM RPCs).
        if let Some(cached) = self.lookup(target, pointer.offset) {
            if let Ok(Ok(Some(record))) = timeout(
                IO_TIMEOUT,
                read_one_from_extent(&self.inner, target, &cached, pointer.offset, pointer.length),
            )
            .await
                && let Ok(data) = pointer.decode(stream, queue, generation, id, &record)
            {
                return Ok(data);
            }
            self.evict_extent(target, cached.extent_id);
        }
        // Cold / fallback path: seek via SM, refresh cache, and retry on rollover/failover.
        let read = async {
            for delay_ms in [0, 5, 20] {
                if delay_ms != 0 {
                    sleep(Duration::from_millis(delay_ms)).await;
                }
                if let Ok(extent) = self.inner.seek_extent(target, Offset(pointer.offset)).await
                    && let Ok(Some(record)) = read_one_from_extent(
                        &self.inner,
                        target,
                        &extent,
                        pointer.offset,
                        pointer.length,
                    )
                    .await
                    && let Ok(data) = pointer.decode(stream, queue, generation, id, &record)
                {
                    self.insert(target, extent);
                    return Some(data);
                }
            }
            None
        };
        if let Ok(Some(data)) = timeout(IO_TIMEOUT, read).await {
            return Ok(data);
        }
        log::error!(
            "SQS live payload missing or unverifiable after bounded reads; refusing delivery"
        );
        Err(Error::ServiceUnavailable)
    }

    async fn read_batch(
        &self,
        stream: u64,
        queue: Uuid,
        generation: u64,
        items: &[(Uuid, &Pointer)],
    ) -> Result<Vec<Value>> {
        if items.is_empty() {
            return Ok(Vec::new());
        }
        if items.len() == 1 {
            let (id, ptr) = items[0];
            return Ok(vec![self.read(stream, queue, generation, id, ptr).await?]);
        }
        let target = stream_id(stream)?;
        for &(_, p) in items {
            if p.stream != stream || p.offset == 0 || p.span != 1 || p.length > MAX_RECORD_BYTES {
                return Err(Error::ServiceUnavailable);
            }
        }
        let runs = contiguous_offset_runs(items);
        let chunks = try_join_all(runs.into_iter().map(|(s, e, wire_bytes)| async move {
            let slice = &items[s..e];
            if slice.len() >= 2
                && let Some(cached) = self.lookup(target, slice[0].1.offset)
                && (cached.state == ExtentState::Mutable
                    || slice[slice.len() - 1].1.offset < cached.end_offset)
            {
                let max_bytes = u32::try_from(wire_bytes).unwrap_or(u32::MAX);
                if let Ok(Ok((records, hwm, _, primary))) = timeout(
                    IO_TIMEOUT,
                    self.inner.read_extent_bounded(
                        target,
                        &cached,
                        Offset(slice[0].1.offset),
                        slice.len() as u32,
                        max_bytes,
                    ),
                )
                .await
                    && records.len() == slice.len()
                    && let Ok(end) = committed_end(cached.state, cached.end_offset, hwm.0, primary)
                {
                    let decoded: Result<Vec<Value>> = slice
                        .iter()
                        .zip(&records)
                        .map(|(&(id, ptr), rec)| {
                            if !valid_position(ptr.offset, rec.offset.0, rec.offset_span, end)
                                || rec.payload.len() != ptr.length
                            {
                                return Err(Error::ServiceUnavailable);
                            }
                            ptr.decode(stream, queue, generation, id, rec)
                        })
                        .collect();
                    if let Ok(vals) = decoded {
                        return Ok(vals);
                    }
                }
                self.evict_extent(target, cached.extent_id);
            }
            try_join_all(
                slice
                    .iter()
                    .map(|&(id, ptr)| self.read(stream, queue, generation, id, ptr)),
            )
            .await
        }))
        .await?;
        Ok(chunks.into_iter().flatten().collect())
    }

    async fn verify(&self, name: &str, stream: u64) -> Result<()> {
        self.inner.verify(name, stream).await
    }

    async fn reclaim(&self, name: &str, stream: u64) -> Result<()> {
        if let Ok(target) = stream_id(stream) {
            self.evict_stream(target);
        }
        self.inner.reclaim(name, stream).await
    }
}

#[cfg(test)]
mod tests {
    use serde_json::json;

    use super::*;

    #[test]
    fn bound_stream_names_and_ids_are_checked_before_use() {
        let queue = Uuid::from_u128(1);
        let cluster = "a".repeat(64);
        let name = format!("sqs/v1/{cluster}/{queue}/0");
        assert_eq!(private_queue(&name), Ok(queue));
        for invalid in [
            name.replace("sqs/", "another/"),
            name.replace(&cluster, "abcd"),
            name.replace(&cluster, ""),
            name.replace("/0", "/1"),
            format!("{name}/0"),
        ] {
            assert!(private_queue(&invalid).is_err());
        }
        assert!(stream_id(0).is_err());
        assert!(stream_id(u64::from(u32::MAX) + 1).is_err());
        assert_eq!(stream_id(7), Ok(StreamId(7)));
    }

    #[tokio::test]
    async fn invalid_bindings_never_contact_stream_manager() {
        use tokio::net::TcpListener;

        let sm = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let client = ClusterClient::new(vec![sm.local_addr().unwrap().to_string()]);
        let queue = Uuid::from_u128(7);
        let other = Uuid::from_u128(8);
        let name = format!("sqs/v1/{}/{queue}/0", "a".repeat(64));
        let pointer = Pointer::new(3, 1, 1, b"test");
        let calls = async {
            assert!(client.provision(&name, other, queue, None).await.is_err());
            assert!(
                client
                    .provision(&name, queue, other, Some(u64::MAX))
                    .await
                    .is_err()
            );
            assert!(client.reclaim("another/stream", 1).await.is_err());
            assert!(
                PayloadLog::append(&client, u64::MAX, queue, 1, other, &Value::Null)
                    .await
                    .is_err()
            );
            assert!(
                PayloadLog::read(&client, 4, queue, 1, other, &pointer)
                    .await
                    .is_err()
            );
        };
        tokio::select! {
            () = calls => (),
            _ = sm.accept() => panic!("invalid binding reached stream manager"),
        }
    }

    #[test]
    fn provisioning_marker_is_stable_and_operation_specific() {
        let queue = Uuid::from_u128(11);
        let operation = Uuid::from_u128(12);
        let expected = marker(queue, operation);
        assert_eq!(marker(queue, operation), expected);
        assert_ne!(marker(Uuid::nil(), operation), expected);
        assert_ne!(marker(queue, Uuid::nil()), expected);
        assert_eq!(
            marker_digest(queue, operation),
            <[u8; 32]>::from(Sha256::digest(expected))
        );
    }

    #[test]
    fn only_primary_watermark_or_sealed_end_is_authoritative() {
        assert_eq!(committed_end(ExtentState::Mutable, 0, 9, true), Ok(9));
        assert!(committed_end(ExtentState::Mutable, 0, 9, false).is_err());
        assert_eq!(committed_end(ExtentState::Immutable, 4, 9, false), Ok(4));
        assert_eq!(committed_end(ExtentState::Flushed, 4, 0, false), Ok(4));
        assert!(committed_end(ExtentState::Unspecified, 4, 9, true).is_err());
    }

    #[test]
    fn payload_requires_complete_record_and_pointer_identity() {
        let queue = Uuid::from_u128(7);
        let id = Uuid::from_u128(8);
        let data = json!({"Body":"a\n<>&", "MessageAttributes":{"a":{"BinaryValue":"AA=="}}});
        let payload = encode(queue, 2, id, &data).unwrap();
        let mut record = StreamRecord {
            offset: Offset(12),
            offset_span: 1,
            timestamp_ms: 91,
            payload,
        };
        let p = Pointer::new(42, 12, 91, &record.payload);
        let encoded = serde_json::to_vec(&p).unwrap();
        let p: Pointer = serde_json::from_slice(&encoded).unwrap();
        assert_eq!(p.decode(42, queue, 2, id, &record), Ok(data));
        assert!(p.decode(43, queue, 2, id, &record).is_err());
        assert!(p.decode(42, id, 2, id, &record).is_err());
        assert!(p.decode(42, queue, 3, id, &record).is_err());
        assert!(p.decode(42, queue, 2, queue, &record).is_err());
        for invalid in [
            Pointer {
                span: 2,
                ..p.clone()
            },
            Pointer {
                length: 1,
                ..p.clone()
            },
            Pointer {
                timestamp_ms: 90,
                ..p.clone()
            },
            Pointer {
                digest: [0; 32],
                ..p.clone()
            },
        ] {
            assert!(invalid.decode(42, queue, 2, id, &record).is_err());
        }
        let mut body: Message<Value> = ciborium::from_reader(record.payload.as_ref()).unwrap();
        body.version = VERSION + 1;
        let mut bytes = Vec::new();
        ciborium::into_writer(&body, &mut bytes).unwrap();
        record.payload = bytes.into();
        let future = Pointer::new(42, 12, 91, &record.payload);
        assert!(future.decode(42, queue, 2, id, &record).is_err());
    }

    #[test]
    fn worst_case_escaped_body_fits_one_journal_entry() {
        let data = json!({"MessageBody": "\n".repeat(1024 * 1024)});
        let payload = encode(Uuid::nil(), 0, Uuid::nil(), &data).unwrap();
        assert!(payload.len() <= 1024 * 1024 + 1024);
    }

    #[test]
    fn expanded_payload_has_a_finite_limit() {
        let data = Value::String("x".repeat(MAX_RECORD_BYTES));
        assert_eq!(
            encode(Uuid::nil(), 0, Uuid::nil(), &data),
            Err(Error::InvalidParameterValue)
        );
    }

    #[test]
    fn only_exact_committed_unit_records_are_visible() {
        assert!(valid_position(9, 9, 1, 10));
        assert!(!valid_position(9, 8, 1, 10));
        assert!(!valid_position(9, 10, 1, 11));
        assert!(!valid_position(9, 9, 2, 11));
        assert!(!valid_position(9, 9, 0, 10));
        assert!(!valid_position(9, 9, 1, 9));
        assert!(!valid_position(u64::MAX, u64::MAX, 1, u64::MAX));
    }

    #[test]
    fn contiguous_offset_runs_group_adjacent_and_respect_byte_cap() {
        let mk = |off: u64, len: usize| Pointer {
            stream: 1,
            offset: off,
            span: 1,
            timestamp_ms: 1,
            length: len,
            digest: [0; 32],
        };
        let p = [
            mk(10, 1024),
            mk(11, 1024),
            mk(12, 1024),
            mk(20, 1024),
            mk(21, 1024),
        ];
        let items: Vec<(Uuid, &Pointer)> = p.iter().map(|ptr| (Uuid::nil(), ptr)).collect();
        let runs = contiguous_offset_runs(&items);
        assert_eq!(runs.len(), 2);
        assert_eq!((runs[0].0, runs[0].1), (0, 3));
        assert_eq!((runs[1].0, runs[1].1), (3, 5));

        // Respects MAX_READ_BATCH_WIRE_BYTES cap even when offsets are contiguous.
        let big = [mk(1, 1_500_000), mk(2, 1_500_000), mk(3, 1_500_000)];
        let big_items: Vec<(Uuid, &Pointer)> = big.iter().map(|ptr| (Uuid::nil(), ptr)).collect();
        let big_runs = contiguous_offset_runs(&big_items);
        assert_eq!(big_runs.len(), 2);
        assert_eq!((big_runs[0].0, big_runs[0].1), (0, 2));
        assert_eq!((big_runs[1].0, big_runs[1].1), (2, 3));
    }
}
