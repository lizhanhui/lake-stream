//! Single-writer SlateDB WAL backed by a dedicated Lake Stream stream.
//!
//! This adapter requires external ownership serialization. Producer epochs are
//! a second line of defense, not a replacement for a cross-store lease.
//!
//! Check batch sizes before submitting writes. An encoded frame larger than
//! [`MAX_FRAME_BYTES`] fails `WalWriter::append` and shuts down the current
//! SlateDB instance, not just the offending operation. Budget 52 bytes plus
//! 26 bytes per row and all key and value bytes (both timestamps present).
mod codec;
mod replay;
mod writer;
pub use replay::unreferenced_through;
pub use slatedb;
/// Maximum encoded WAL batch size including framing and CRC.
pub const MAX_FRAME_BYTES: usize = codec::MAX_FRAME;

use async_trait::async_trait;
use bytes::Bytes;
use client::AppendEntryInput;
pub use client::ClusterClient;
pub use common::errors::StorageError;
use common::types::{
    EntrySequence, ExtentPolicy, ExtentState, Offset, StreamRecord, TimestampType,
};
pub use common::types::{StorageClass, StreamId};
use slatedb::wal::{WalError, WriterInit, WriterInitResult, WriterManifest};
use snafu::{Location, Snafu};
use snafu_virtstack::stack_trace_debug;
use std::sync::Arc;
use std::time::Duration;

pub type Result<T> = std::result::Result<T, WalError>;

/// Structured WAL validation/corruption cause wrapped inside [`WalError::DataError`]
/// so SlateDB logs and callers receive SNAFU virtual stack locations.
#[derive(Snafu)]
#[stack_trace_debug]
pub enum LakeWalError {
    #[snafu(display("invalid Lake Stream WAL state: {message}"))]
    InvalidData {
        message: String,
        #[snafu(implicit)]
        location: Location,
    },
}

#[track_caller]
fn invalid(s: &str) -> WalError {
    WalError::DataError(Arc::new(
        InvalidDataSnafu {
            message: s.to_owned(),
        }
        .build(),
    ))
}
fn unavailable(e: impl std::error::Error + Send + Sync + 'static) -> WalError {
    WalError::Unavailable(Arc::new(e))
}

/// Keep this binding with the database. Generate a fresh nonzero generation
/// for every new database. Do not infer the stream identity from its name.
#[derive(Clone, Debug)]
pub struct Config {
    pub name: String,
    pub generation: u128,
    pub replication_factor: u8,
    pub storage_class: StorageClass,
    /// Explicit opt-in: S3 and Memory ACKs do not guarantee power-loss safety.
    pub allow_volatile: bool,
    /// Outstanding native RPC limit (1..=5); not part of the persisted binding.
    /// With pipelining, client retries can reorder on failover. Sequence
    /// rejections are retried once in order; a persistent error closes the WAL.
    pub max_in_flight: usize,
    /// Refresh this WAL producer with an empty record after this much idle time.
    /// Choose an interval well below the smallest node expiry. Default: 24 hours.
    pub producer_keepalive: Duration,
}
impl Config {
    pub fn new(name: impl Into<String>, generation: u128) -> Self {
        Self {
            name: name.into(),
            generation,
            replication_factor: 3,
            storage_class: StorageClass::JournalS3,
            allow_volatile: false,
            max_in_flight: 1,
            producer_keepalive: Duration::from_secs(24 * 60 * 60),
        }
    }
    fn validate(&self) -> Result<()> {
        if self.producer_keepalive.is_zero() {
            return Err(invalid("producer keepalive must be positive"));
        }
        if !(1..=common::producer_state::NUM_BATCHES_TO_RETAIN).contains(&self.max_in_flight) {
            return Err(invalid("max_in_flight outside producer retry window"));
        }
        if self.name.is_empty()
            || self.name.len() > 1024
            || self.generation == 0
            || self.replication_factor == 0
        {
            return Err(invalid("invalid stream name, generation or RF"));
        }
        if !self.storage_class.uses_journal() && !self.allow_volatile {
            return Err(invalid("non-journal storage requires allow_volatile"));
        }
        Ok(())
    }
}

#[async_trait]
trait Log: Send + Sync {
    async fn tail(&self) -> Result<u64>;
    async fn poll_tail(&self, _primary: &mut Option<String>) -> Result<u64> {
        self.tail().await
    }
    async fn page(&self, start: u64, count: u32) -> Result<Vec<StreamRecord>>;
    async fn append(
        &self,
        start: u64,
        epoch: i16,
        sequence: i32,
        frames: Vec<Bytes>,
        enqueued: Option<tokio::sync::oneshot::Sender<()>>,
    ) -> Result<u64>;
    async fn trim_offset(&self) -> Result<u64>;
}

fn read_limit(state: ExtentState, end: u64, high: Offset) -> Result<u64> {
    match state {
        ExtentState::Mutable => Ok(high.0),
        // A cold read can be served by a node whose local watermark lags
        // the immutable extent's authoritative exclusive end.
        ExtentState::Immutable | ExtentState::Flushed => Ok(end),
        ExtentState::Unspecified => Err(invalid("unknown extent state")),
    }
}

struct Native {
    client: Arc<ClusterClient>,
    id: StreamId,
    writer_token: u64,
}
#[async_trait]
impl Log for Native {
    async fn tail(&self) -> Result<u64> {
        self.poll_tail(&mut None).await
    }
    async fn poll_tail(&self, primary: &mut Option<String>) -> Result<u64> {
        // Cache the route only for a live tailer. Recovery must resolve it
        // afresh, and must never fall back to a potentially stale SM offset.
        if let Some(addr) = primary.as_deref()
            && let Ok(en) = self.client.get_extent_node_client(addr).await
            && let Ok(high) = en.query_primary_offset(self.id).await
        {
            return Ok(high.0);
        }
        let (_, _, addr) = self
            .client
            .wait_stream_ready(self.id, Duration::from_secs(15))
            .await
            .map_err(unavailable)?;
        let en = self
            .client
            .get_extent_node_client(&addr)
            .await
            .map_err(unavailable)?;
        let high = en
            .query_primary_offset(self.id)
            .await
            .map_err(unavailable)?;
        *primary = Some(addr);
        Ok(high.0)
    }
    async fn page(&self, start: u64, count: u32) -> Result<Vec<StreamRecord>> {
        let info = self
            .client
            .seek_extent(self.id, Offset(start))
            .await
            .map_err(unavailable)?;
        let (rows, high, _, _) = self
            .client
            .read_extent_bounded(self.id, &info, Offset(start), count, 4 << 20)
            .await
            .map_err(unavailable)?;
        let limit = read_limit(info.state, info.end_offset, high)?;
        if rows
            .iter()
            .any(|r| r.offset.0 >= limit || r.offset_span != 1)
        {
            return Err(invalid("read exceeded committed watermark"));
        }
        Ok(rows)
    }
    async fn append(
        &self,
        start: u64,
        epoch: i16,
        sequence: i32,
        frames: Vec<Bytes>,
        enqueued: Option<tokio::sync::oneshot::Sender<()>>,
    ) -> Result<u64> {
        let items: Vec<_> = frames
            .into_iter()
            .enumerate()
            .map(|(i, payload)| AppendEntryInput {
                payload,
                offset_span: 1,
                timestamp_ms: 0,
                sequence: Some(EntrySequence {
                    producer_id: 1,
                    producer_epoch: epoch,
                    base_sequence: sequence + i as i32,
                }),
            })
            .collect();
        let ack = self
            .client
            .append_entries_with_writer_token(self.id, &items, self.writer_token, enqueued)
            .await
            .map_err(|err| match err {
                common::errors::StorageError::InvalidProducerEpoch { .. }
                | common::errors::StorageError::WriterFenced { .. } => WalError::Fenced,
                other => unavailable(other),
            })?;
        // Only a writer fence may move forward relative to the observed tail.
        let fence = epoch > 0 && sequence == 0;
        if ack.base_offset.0 < start
            || (!fence && ack.base_offset.0 != start)
            || ack.entry_count as usize != items.len()
            || ack.offset_span != ack.entry_count
            || ack.trim_offset > ack.base_offset.0
        {
            return Err(invalid("unexpected ACK offset, span or retention floor"));
        }
        Ok(ack.base_offset.0)
    }
    async fn trim_offset(&self) -> Result<u64> {
        self.client
            .stream_trim_offset(self.id)
            .await
            .map_err(unavailable)
    }
}

/// Clone for the independent reader and GC hooks. Use exactly one writer.
#[derive(Clone)]
pub struct LakeWal {
    recovery_floor: u64,
    writer_token: u64,
    sealed_end: Option<u64>,
    write_gate: Option<tokio::sync::watch::Receiver<bool>>,
    log: Arc<dyn Log>,
    config: Config,
    id: StreamId,
}
impl LakeWal {
    /// Provision once. Persist the returned stream ID alongside the Config.
    pub async fn create(client: Arc<ClusterClient>, config: Config) -> Result<Self> {
        Self::create_inner(client, config, 0).await
    }

    /// Provision a managed WAL stream bound to an initial durable `writer_token` (`>= 1`).
    pub async fn create_managed(
        client: Arc<ClusterClient>,
        config: Config,
        writer_token: u64,
    ) -> Result<Self> {
        if writer_token == 0 {
            return Err(invalid("managed WAL requires writer_token >= 1"));
        }
        if config.storage_class == StorageClass::Memory {
            return Err(invalid("managed WAL cannot use Memory storage class"));
        }
        Self::create_inner(client, config, writer_token).await
    }

    async fn create_inner(
        client: Arc<ClusterClient>,
        config: Config,
        writer_token: u64,
    ) -> Result<Self> {
        config.validate()?;
        let id = client
            .create_managed_wal_stream(
                &config.name,
                config.replication_factor,
                config.storage_class,
                TimestampType::LogAppendTime,
                ExtentPolicy::default(),
                writer_token,
            )
            .await
            .map_err(unavailable)?;
        let wal = Self {
            recovery_floor: 0,
            writer_token,
            sealed_end: None,
            write_gate: None,
            log: Arc::new(Native {
                client,
                id,
                writer_token,
            }),
            id,
            config,
        };
        if wal.log.tail().await? != 0 {
            return Err(invalid("not a fresh stream"));
        }
        wal.log
            .append(0, 0, 0, vec![codec::header(&wal.config, id.0)], None)
            .await?;
        wal.verify().await?;
        Ok(wal)
    }

    /// Reject a regressed tail between SM seal and SlateDB writer initialization.
    pub fn with_recovery_floor(mut self, committed_end: u64) -> Self {
        self.recovery_floor = committed_end;
        self
    }

    /// Gate new appends and keepalives until the caller verifies writer and compactor claims.
    pub fn with_write_gate(mut self, gate: tokio::sync::watch::Receiver<bool>) -> Self {
        self.write_gate = Some(gate);
        self
    }

    pub fn stream_id(&self) -> StreamId {
        self.id
    }

    /// Resolve without creating or adopting a replacement stream.
    pub async fn open(client: Arc<ClusterClient>, config: Config, id: StreamId) -> Result<Self> {
        Self::open_inner(client, config, id, 0, None).await
    }

    /// Open a managed WAL stream bound to `writer_token` (`>= 1`) and an optional fixed
    /// SM-fenced replay boundary `sealed_end` (exclusive).
    pub async fn open_managed(
        client: Arc<ClusterClient>,
        config: Config,
        id: StreamId,
        writer_token: u64,
        sealed_end: Option<u64>,
    ) -> Result<Self> {
        if writer_token == 0 {
            return Err(invalid("managed WAL requires writer_token >= 1"));
        }
        if config.storage_class == StorageClass::Memory {
            return Err(invalid("managed WAL cannot use Memory storage class"));
        }
        Self::open_inner(client, config, id, writer_token, sealed_end).await
    }

    async fn open_inner(
        client: Arc<ClusterClient>,
        config: Config,
        id: StreamId,
        writer_token: u64,
        sealed_end: Option<u64>,
    ) -> Result<Self> {
        config.validate()?;
        if client
            .describe_stream_by_name(&config.name)
            .await
            .map_err(unavailable)?
            != id
        {
            return Err(invalid("stream identity changed"));
        }
        let wal = Self {
            recovery_floor: 0,
            writer_token,
            sealed_end,
            write_gate: None,
            log: Arc::new(Native {
                client,
                id,
                writer_token,
            }),
            config,
            id,
        };
        wal.verify().await?;
        Ok(wal)
    }
    /// Verify stream binding header when offset 0 is still retained, and return the current
    /// `trim_offset` so callers can enforce `trim_offset <= required_replay_start`.
    ///
    /// When StreamManager age-based retention has trimmed old extents (`trim_offset > 0`),
    /// offset 0 is no longer readable; identity is anchored by `binding.json` + stream name/ID
    /// verified in `open()`, and every decoded WAL frame verifies `config.generation` + CRC32.
    async fn verify(&self) -> Result<u64> {
        let trim = self.log.trim_offset().await?;
        if trim == 0 {
            let header = self.log.page(0, 1).await?;
            if !matches!(
                &header[..],
                [r] if r.offset.0 == 0 && r.offset_span == 1
                    && r.payload == codec::header(&self.config, self.id.0)
            ) {
                return Err(invalid("missing or mismatched stream header"));
            }
        }
        Ok(trim)
    }
}

#[async_trait]
impl WriterInit for LakeWal {
    async fn fence_and_init(&self, manifest: &mut WriterManifest) -> Result<WriterInitResult> {
        let epoch = manifest.epoch();
        if epoch == 0 {
            return Err(invalid("zero writer epoch"));
        }
        // When backed by a durable SM/EN writer_token, decouple the full-width u64
        // ownership token from the expiring i16 per-producer deduplication epoch.
        let prod_epoch = if self.writer_token > 0 {
            if epoch != self.writer_token {
                return Err(WalError::Fenced);
            }
            ((epoch - 1) % (i16::MAX as u64)) as i16 + 1
        } else {
            let token = i16::try_from(epoch).map_err(|_| invalid("producer epoch exhausted"))?;
            if token == 0 {
                return Err(invalid("zero writer epoch"));
            }
            token
        };
        let trim = self.verify().await?;
        let next = self.log.tail().await?;
        let state = manifest.manifest();
        let replay_start = state.replay_after_wal_id() + 1;
        if trim > replay_start {
            return Err(WalError::WalTruncated(replay_start));
        }
        if let Some(bound) = self.sealed_end {
            // Managed recovery replays strictly through the SM-sealed boundary; any
            // unexpected tail movement proves concurrent/fenced interference.
            if next != bound {
                return Err(WalError::Fenced);
            }
        }
        if next < self.recovery_floor
            || next <= state.replay_after_wal_id()
            || next < state.next_wal_sst_id()
        {
            return Err(WalError::WalTruncated(next));
        }
        // The old producer may still commit before the server accepts our
        // epoch bump (for legacy non-managed streams). Include that suffix in replay.
        let fence_id = self
            .log
            .append(
                next,
                prod_epoch,
                0,
                vec![codec::fence(self.config.generation, epoch)],
                None,
            )
            .await?;
        if let Some(bound) = self.sealed_end
            && fence_id != bound
        {
            return Err(WalError::Fenced);
        }
        let end = fence_id
            .checked_add(1)
            .ok_or_else(|| invalid("WAL exhausted"))?;
        manifest.refresh().await?;
        if manifest.epoch() != epoch || self.log.tail().await? != end {
            return Err(WalError::Fenced);
        }
        let replay = replay::Cursor::new(self.clone(), replay_start, Some(end), epoch);
        Ok(WriterInitResult {
            replay_iterator: Box::new(replay),
            wal_writer: Box::new(writer::Writer::new(
                self.clone(),
                epoch,
                prod_epoch,
                fence_id,
                state.last_l0_seq(),
            )),
        })
    }
}

#[cfg(test)]
mod tests;
