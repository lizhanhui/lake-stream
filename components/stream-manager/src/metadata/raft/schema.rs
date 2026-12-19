use std::io;
use std::path::Path;
use std::sync::Arc;

use common::config::{RocksDbCompression, RocksDbConfig, RocksDbLogLevel, RocksDbStatsLevel};
use common::errors::{InternalSnafu, StorageError};
use common::types::{
    Epoch, ExtentId, ExtentState, NodeMetrics, NodeState, StorageClass, StreamId, TimestampType,
};
use rocksdb::statistics::StatsLevel;
use rocksdb::{
    BlockBasedOptions, Cache, ColumnFamily, ColumnFamilyDescriptor, DB, DBCompressionType,
    LogLevel, Options,
};

use super::fb::lake_stream::sm_raft as fb;
use crate::metadata::types::{
    ActivationState, ClusterInventorySnapshot, EpochTransitionEventRow, EpochTransitionRow,
    ExtentRow, NodeRow, Phase2State, StreamReplicaRow, StreamRow, TransitionAxis, TransitionKind,
};

// ============================================================================
// Column Family Names
// ============================================================================

pub const CF_RAFT_METADATA: &str = "raft_metadata";
pub const CF_RAFT_LOGS: &str = "raft_logs";
pub const CF_SM_METADATA: &str = "sm_metadata";
pub const CF_STREAMS: &str = "cf_streams";
pub const CF_STREAM_NAMES: &str = "cf_stream_names";
pub const CF_EXTENTS: &str = "cf_extents";
pub const CF_HOT_EXTENTS: &str = "cf_hot_extents";
pub const CF_GC_EXPIRY: &str = "cf_gc_expiry";
pub const CF_REPLICAS: &str = "cf_replicas";
pub const CF_NODES: &str = "cf_nodes";
pub const CF_NODE_METRICS: &str = "cf_node_metrics";
pub const CF_TRANSITIONS: &str = "cf_transitions";
pub const CF_TRANSITIONS_NON_TERMINAL: &str = "cf_transitions_non_terminal";
pub const CF_TRANSITION_EVENTS: &str = "cf_transition_events";

/// All state-machine CFs included in Raft snapshots (order deterministic).
pub const SM_DATA_CFS: &[&str] = &[
    CF_SM_METADATA,
    CF_STREAMS,
    CF_STREAM_NAMES,
    CF_EXTENTS,
    CF_HOT_EXTENTS,
    CF_GC_EXPIRY,
    CF_REPLICAS,
    CF_NODES,
    CF_NODE_METRICS,
    CF_TRANSITIONS,
    CF_TRANSITIONS_NON_TERMINAL,
    CF_TRANSITION_EVENTS,
];

pub const ALL_CFS: &[&str] = &[
    CF_RAFT_METADATA,
    CF_RAFT_LOGS,
    CF_SM_METADATA,
    CF_STREAMS,
    CF_STREAM_NAMES,
    CF_EXTENTS,
    CF_HOT_EXTENTS,
    CF_GC_EXPIRY,
    CF_REPLICAS,
    CF_NODES,
    CF_NODE_METRICS,
    CF_TRANSITIONS,
    CF_TRANSITIONS_NON_TERMINAL,
    CF_TRANSITION_EVENTS,
];

// Metadata keys within `raft_metadata` and `sm_metadata`.
pub const KEY_RAFT_VOTE: &[u8] = b"vote";
pub const KEY_RAFT_COMMITTED: &[u8] = b"committed";
pub const KEY_RAFT_LAST_PURGED: &[u8] = b"last_purged";
pub const KEY_SM_INSTALLING_SNAPSHOT: &[u8] = b"installing_snapshot";

pub const KEY_SM_LAST_APPLIED: &[u8] = b"last_applied";
pub const KEY_SM_LAST_MEMBERSHIP: &[u8] = b"last_membership";
pub const KEY_SM_COUNTERS: &[u8] = b"counters";
pub const KEY_SM_INVENTORY: &[u8] = b"inventory";

/// Opened RocksDB instance paired with its root `Options` handle (retained so
/// live RocksDB statistics tickers remain queryable when enabled).
pub struct OpenedRocksDb {
    pub db: Arc<DB>,
    pub db_options: Arc<Options>,
}

fn map_compression(c: RocksDbCompression) -> DBCompressionType {
    match c {
        RocksDbCompression::None => DBCompressionType::None,
        RocksDbCompression::Lz4 => DBCompressionType::Lz4,
        RocksDbCompression::Zstd => DBCompressionType::Zstd,
    }
}

fn map_log_level(l: RocksDbLogLevel) -> LogLevel {
    match l {
        RocksDbLogLevel::Debug => LogLevel::Debug,
        RocksDbLogLevel::Info => LogLevel::Info,
        RocksDbLogLevel::Warn => LogLevel::Warn,
        RocksDbLogLevel::Error => LogLevel::Error,
        RocksDbLogLevel::Fatal => LogLevel::Fatal,
        RocksDbLogLevel::Header => LogLevel::Header,
    }
}

fn map_stats_level(s: RocksDbStatsLevel) -> StatsLevel {
    match s {
        RocksDbStatsLevel::DisableAll => StatsLevel::DisableAll,
        RocksDbStatsLevel::ExceptHistogramOrTimers => StatsLevel::ExceptHistogramOrTimers,
        RocksDbStatsLevel::ExceptTimers => StatsLevel::ExceptTimers,
        RocksDbStatsLevel::ExceptDetailedTimers => StatsLevel::ExceptDetailedTimers,
        RocksDbStatsLevel::ExceptTimeForMutex => StatsLevel::ExceptTimeForMutex,
        RocksDbStatsLevel::All => StatsLevel::All,
    }
}

/// Open or create the single `rocksdb::DB` instance partitioned by all CFs,
/// applying all DB, CF, shared block-cache, logging, and statistics options
/// from [`RocksDbConfig`].
pub fn open_rocksdb_with_config(data_dir: &Path, cfg: &RocksDbConfig) -> io::Result<OpenedRocksDb> {
    cfg.validate()
        .map_err(|msg| io::Error::new(io::ErrorKind::InvalidInput, msg))?;
    std::fs::create_dir_all(data_dir)?;
    if !cfg.db_log_dir.is_empty() {
        std::fs::create_dir_all(&cfg.db_log_dir)?;
    }

    let mut db_opts = Options::default();
    db_opts.create_if_missing(true);
    db_opts.create_missing_column_families(true);
    db_opts.set_compression_type(map_compression(cfg.compression));
    db_opts.set_bottommost_compression_type(map_compression(cfg.bottommost_compression));

    // Global memtable budget, background concurrency, FD cap, WAL cap, and I/O smoothing.
    if cfg.db_write_buffer_size_bytes > 0 {
        db_opts.set_db_write_buffer_size(cfg.db_write_buffer_size_bytes);
    }
    db_opts.set_max_background_jobs(cfg.max_background_jobs);
    db_opts.set_max_open_files(cfg.max_open_files);
    if cfg.max_total_wal_size_bytes > 0 {
        db_opts.set_max_total_wal_size(cfg.max_total_wal_size_bytes);
    }
    db_opts.set_bytes_per_sync(cfg.bytes_per_sync);
    db_opts.set_wal_bytes_per_sync(cfg.wal_bytes_per_sync);

    // Logging & rotation.
    db_opts.set_log_level(map_log_level(cfg.log_level));
    if !cfg.db_log_dir.is_empty() {
        db_opts.set_db_log_dir(&cfg.db_log_dir);
    }
    db_opts.set_max_log_file_size(cfg.max_log_file_size_bytes);
    db_opts.set_keep_log_file_num(cfg.keep_log_file_num);
    db_opts.set_log_file_time_to_roll(cfg.log_file_time_to_roll_secs);

    // Statistics.
    if cfg.enable_statistics {
        db_opts.enable_statistics();
        db_opts.set_statistics_level(map_stats_level(cfg.stats_level));
    }
    db_opts.set_stats_dump_period_sec(cfg.stats_dump_period_sec);
    db_opts.set_stats_persist_period_sec(cfg.stats_persist_period_sec);

    // One shared LRU block cache across all 14 column families.
    let shared_cache =
        (cfg.block_cache_size_bytes > 0).then(|| Cache::new_lru_cache(cfg.block_cache_size_bytes));

    let cf_descriptors: Vec<ColumnFamilyDescriptor> = ALL_CFS
        .iter()
        .map(|name| {
            let mut opts = Options::default();
            let wb_size = if *name == CF_RAFT_LOGS {
                cfg.raft_log_write_buffer_size_bytes
            } else {
                cfg.write_buffer_size_bytes
            };
            opts.set_write_buffer_size(wb_size);
            opts.set_max_write_buffer_number(cfg.max_write_buffer_number);
            opts.set_min_write_buffer_number_to_merge(cfg.min_write_buffer_number_to_merge);
            opts.set_compression_type(map_compression(cfg.compression));
            opts.set_bottommost_compression_type(map_compression(cfg.bottommost_compression));
            opts.set_level_zero_file_num_compaction_trigger(
                cfg.level_zero_file_num_compaction_trigger,
            );
            opts.set_target_file_size_base(cfg.target_file_size_base_bytes);
            opts.set_max_bytes_for_level_base(cfg.max_bytes_for_level_base_bytes);

            let mut table_opts = BlockBasedOptions::default();
            table_opts.set_block_size(cfg.block_size_bytes);
            if let Some(ref cache) = shared_cache {
                table_opts.set_block_cache(cache);
                table_opts.set_cache_index_and_filter_blocks(cfg.cache_index_and_filter_blocks);
                table_opts.set_pin_l0_filter_and_index_blocks_in_cache(
                    cfg.pin_l0_filter_and_index_blocks_in_cache,
                );
            } else {
                table_opts.disable_cache();
            }
            if cfg.bloom_filter_bits_per_key > 0.0 {
                table_opts.set_bloom_filter(cfg.bloom_filter_bits_per_key, false);
            }
            opts.set_block_based_table_factory(&table_opts);

            ColumnFamilyDescriptor::new(*name, opts)
        })
        .collect();

    let db = DB::open_cf_descriptors(&db_opts, data_dir, cf_descriptors)
        .map_err(|e| io::Error::other(format!("open rocksdb at {}: {e}", data_dir.display())))?;
    Ok(OpenedRocksDb {
        db: Arc::new(db),
        db_options: Arc::new(db_opts),
    })
}

/// Open or create the single `rocksdb::DB` instance with default workload-tuned
/// [`RocksDbConfig`] settings.
pub fn open_rocksdb(data_dir: &Path) -> io::Result<Arc<DB>> {
    Ok(open_rocksdb_with_config(data_dir, &RocksDbConfig::default())?.db)
}

#[inline]
pub fn cf<'a>(db: &'a DB, name: &str) -> &'a ColumnFamily {
    db.cf_handle(name)
        .unwrap_or_else(|| panic!("missing RocksDB column family '{name}'"))
}

// ============================================================================
// Big-Endian Composite Key Encoders & Decoders
// ============================================================================

#[inline]
pub fn raft_log_key(index: u64) -> [u8; 8] {
    index.to_be_bytes()
}

#[inline]
pub fn decode_raft_log_key(key: &[u8]) -> Option<u64> {
    let arr: [u8; 8] = key.try_into().ok()?;
    Some(u64::from_be_bytes(arr))
}

#[inline]
pub fn stream_key(stream_id: StreamId) -> [u8; 4] {
    stream_id.0.to_be_bytes()
}

#[inline]
pub fn decode_stream_id_bytes(val: &[u8]) -> Option<StreamId> {
    let arr: [u8; 4] = val.try_into().ok()?;
    Some(StreamId(u32::from_be_bytes(arr)))
}

#[inline]
pub fn extent_key(stream_id: StreamId, extent_id: ExtentId) -> [u8; 8] {
    let mut buf = [0u8; 8];
    buf[0..4].copy_from_slice(&stream_id.0.to_be_bytes());
    buf[4..8].copy_from_slice(&extent_id.0.to_be_bytes());
    buf
}

#[inline]
pub fn extent_stream_prefix(stream_id: StreamId) -> [u8; 4] {
    stream_id.0.to_be_bytes()
}

#[inline]
pub fn hot_extent_key(state: ExtentState, stream_id: StreamId, extent_id: ExtentId) -> [u8; 9] {
    let mut buf = [0u8; 9];
    buf[0] = state.as_u8();
    buf[1..5].copy_from_slice(&stream_id.0.to_be_bytes());
    buf[5..9].copy_from_slice(&extent_id.0.to_be_bytes());
    buf
}

#[inline]
pub fn hot_extent_state_prefix(state: ExtentState) -> [u8; 1] {
    [state.as_u8()]
}

#[inline]
pub fn hot_extent_state_stream_prefix(state: ExtentState, stream_id: StreamId) -> [u8; 5] {
    let mut buf = [0u8; 5];
    buf[0] = state.as_u8();
    buf[1..5].copy_from_slice(&stream_id.0.to_be_bytes());
    buf
}

#[inline]
pub fn gc_expiry_key(eligible_ts_ms: u64, stream_id: StreamId, extent_id: ExtentId) -> [u8; 16] {
    let mut buf = [0u8; 16];
    buf[0..8].copy_from_slice(&eligible_ts_ms.to_be_bytes());
    buf[8..12].copy_from_slice(&stream_id.0.to_be_bytes());
    buf[12..16].copy_from_slice(&extent_id.0.to_be_bytes());
    buf
}

#[inline]
pub fn decode_gc_expiry_key(key: &[u8]) -> Option<(u64, StreamId, ExtentId)> {
    if key.len() != 16 {
        return None;
    }
    let ts = u64::from_be_bytes(key[0..8].try_into().ok()?);
    let sid = u32::from_be_bytes(key[8..12].try_into().ok()?);
    let eid = u32::from_be_bytes(key[12..16].try_into().ok()?);
    Some((ts, StreamId(sid), ExtentId(eid)))
}

pub fn replica_key(stream_id: StreamId, epoch: Epoch, role: u8, node_addr: &str) -> Vec<u8> {
    let mut buf = Vec::with_capacity(9 + node_addr.len());
    buf.extend_from_slice(&stream_id.0.to_be_bytes());
    buf.extend_from_slice(&epoch.0.to_be_bytes());
    buf.push(role);
    buf.extend_from_slice(node_addr.as_bytes());
    buf
}

#[inline]
pub fn replica_stream_prefix(stream_id: StreamId) -> [u8; 4] {
    stream_id.0.to_be_bytes()
}

#[inline]
pub fn replica_epoch_prefix(stream_id: StreamId, epoch: Epoch) -> [u8; 8] {
    let mut buf = [0u8; 8];
    buf[0..4].copy_from_slice(&stream_id.0.to_be_bytes());
    buf[4..8].copy_from_slice(&epoch.0.to_be_bytes());
    buf
}

#[inline]
pub fn transition_key(stream_id: StreamId, epoch: Epoch, kind: TransitionKind) -> [u8; 9] {
    let mut buf = [0u8; 9];
    buf[0..4].copy_from_slice(&stream_id.0.to_be_bytes());
    buf[4..8].copy_from_slice(&epoch.0.to_be_bytes());
    buf[8] = kind.as_u8();
    buf
}

#[inline]
pub fn transition_stream_prefix(stream_id: StreamId) -> [u8; 4] {
    stream_id.0.to_be_bytes()
}

#[inline]
pub fn transition_non_terminal_key(
    updated_at_ms: u64,
    stream_id: StreamId,
    epoch: Epoch,
    kind: TransitionKind,
) -> [u8; 17] {
    let mut buf = [0u8; 17];
    buf[0..8].copy_from_slice(&updated_at_ms.to_be_bytes());
    buf[8..12].copy_from_slice(&stream_id.0.to_be_bytes());
    buf[12..16].copy_from_slice(&epoch.0.to_be_bytes());
    buf[16] = kind.as_u8();
    buf
}

#[inline]
pub fn decode_transition_non_terminal_key(
    key: &[u8],
) -> Option<(u64, StreamId, Epoch, TransitionKind)> {
    if key.len() != 17 {
        return None;
    }
    let ts = u64::from_be_bytes(key[0..8].try_into().ok()?);
    let sid = u32::from_be_bytes(key[8..12].try_into().ok()?);
    let ep = u32::from_be_bytes(key[12..16].try_into().ok()?);
    let kind = TransitionKind::from_u8(key[16])?;
    Some((ts, StreamId(sid), Epoch(ep), kind))
}

#[inline]
pub fn transition_event_key(
    stream_id: StreamId,
    epoch: Epoch,
    kind: TransitionKind,
    event_id: u64,
) -> [u8; 17] {
    let mut buf = [0u8; 17];
    buf[0..4].copy_from_slice(&stream_id.0.to_be_bytes());
    buf[4..8].copy_from_slice(&epoch.0.to_be_bytes());
    buf[8] = kind.as_u8();
    buf[9..17].copy_from_slice(&event_id.to_be_bytes());
    buf
}

#[inline]
pub fn transition_event_prefix(stream_id: StreamId, epoch: Epoch, kind: TransitionKind) -> [u8; 9] {
    transition_key(stream_id, epoch, kind)
}

/// Compute the lexicographic exclusive upper bound for a key prefix, or `None`
/// if all bytes are `0xFF`.
pub fn prefix_upper_bound(prefix: &[u8]) -> Option<Vec<u8>> {
    let mut upper = prefix.to_vec();
    for b in upper.iter_mut().rev() {
        if *b < 0xFF {
            *b += 1;
            return Some(upper);
        }
        *b = 0;
    }
    None
}

// ============================================================================
// Domain Record Structs + FlatBuffers Codecs
// ============================================================================

fn fb_err(ctx: &str, e: impl std::fmt::Display) -> StorageError {
    InternalSnafu {
        message: format!("decode FlatBuffers {ctx}: {e}"),
    }
    .build()
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct CountersRecord {
    pub next_stream_id: u32,
    pub next_transition_id: u64,
    pub next_event_id: u64,
    pub last_stamped_ms: u64,
}

impl Default for CountersRecord {
    fn default() -> Self {
        Self {
            next_stream_id: 1,
            next_transition_id: 1,
            next_event_id: 1,
            last_stamped_ms: 0,
        }
    }
}

impl CountersRecord {
    pub fn encode(&self) -> Vec<u8> {
        let mut b = flatbuffers::FlatBufferBuilder::with_capacity(64);
        let root = fb::SmCounters::create(
            &mut b,
            &fb::SmCountersArgs {
                next_stream_id: self.next_stream_id,
                next_transition_id: self.next_transition_id,
                next_event_id: self.next_event_id,
                last_stamped_ms: self.last_stamped_ms,
            },
        );
        b.finish(root, None);
        b.finished_data().to_vec()
    }

    pub fn decode(bytes: &[u8]) -> Result<Self, StorageError> {
        let t = flatbuffers::root::<fb::SmCounters>(bytes).map_err(|e| fb_err("SmCounters", e))?;
        Ok(Self {
            next_stream_id: t.next_stream_id(),
            next_transition_id: t.next_transition_id(),
            next_event_id: t.next_event_id(),
            last_stamped_ms: t.last_stamped_ms(),
        })
    }
}

pub fn encode_inventory(inv: &ClusterInventorySnapshot) -> Vec<u8> {
    let mut b = flatbuffers::FlatBufferBuilder::with_capacity(96);
    let root = fb::SmInventory::create(
        &mut b,
        &fb::SmInventoryArgs {
            nodes_alive: inv.nodes_alive,
            nodes_draining: inv.nodes_draining,
            nodes_dead: inv.nodes_dead,
            streams_total: inv.streams_total,
            extents_mutable: inv.extents_mutable,
            extents_immutable: inv.extents_immutable,
            extents_flushed: inv.extents_flushed,
        },
    );
    b.finish(root, None);
    b.finished_data().to_vec()
}

pub fn decode_inventory(bytes: &[u8]) -> Result<ClusterInventorySnapshot, StorageError> {
    let t = flatbuffers::root::<fb::SmInventory>(bytes).map_err(|e| fb_err("SmInventory", e))?;
    Ok(ClusterInventorySnapshot {
        nodes_alive: t.nodes_alive(),
        nodes_draining: t.nodes_draining(),
        nodes_dead: t.nodes_dead(),
        streams_total: t.streams_total(),
        extents_mutable: t.extents_mutable(),
        extents_immutable: t.extents_immutable(),
        extents_flushed: t.extents_flushed(),
    })
}

#[derive(Debug, Clone)]
pub struct StreamRecord {
    pub stream_id: StreamId,
    pub stream_name: String,
    pub replication_factor: u8,
    pub min_extent_capacity: u32,
    pub max_extent_capacity: u32,
    pub extent_growth_factor: u8,
    pub cache_extents: u16,
    pub enable_extent_pool: bool,
    pub storage_class: StorageClass,
    pub timestamp_type: TimestampType,
    pub epoch: Epoch,
    pub trim_offset: u64,
    pub next_extent_id: u32,
    pub producer_state: Option<Vec<u8>>,
    pub created_at_ms: u64,
    pub updated_at_ms: u64,
}

impl StreamRecord {
    pub fn to_stream_row(&self) -> StreamRow {
        StreamRow {
            stream_id: self.stream_id,
            stream_name: self.stream_name.clone(),
            replication_factor: self.replication_factor,
            min_extent_capacity: self.min_extent_capacity,
            max_extent_capacity: self.max_extent_capacity,
            cache_extents: self.cache_extents,
            extent_growth_factor: self.extent_growth_factor,
            enable_extent_pool: self.enable_extent_pool,
            storage_class: self.storage_class,
            timestamp_type: self.timestamp_type,
            trim_offset: self.trim_offset,
        }
    }

    pub fn encode(&self) -> Vec<u8> {
        let cap = 160 + self.stream_name.len() + self.producer_state.as_ref().map_or(0, Vec::len);
        let mut b = flatbuffers::FlatBufferBuilder::with_capacity(cap);
        let name_off = b.create_string(&self.stream_name);
        let ps_off = self
            .producer_state
            .as_deref()
            .filter(|v| !v.is_empty())
            .map(|v| b.create_vector(v));
        let root = fb::StoredStream::create(
            &mut b,
            &fb::StoredStreamArgs {
                stream_id: self.stream_id.0,
                stream_name: Some(name_off),
                replication_factor: self.replication_factor,
                min_extent_capacity: self.min_extent_capacity,
                max_extent_capacity: self.max_extent_capacity,
                extent_growth_factor: self.extent_growth_factor,
                cache_extents: self.cache_extents,
                enable_extent_pool: self.enable_extent_pool,
                storage_class: self.storage_class.as_u8(),
                timestamp_type: self.timestamp_type.as_u8(),
                epoch: self.epoch.0,
                trim_offset: self.trim_offset,
                next_extent_id: self.next_extent_id,
                producer_state: ps_off,
                created_at_ms: self.created_at_ms,
                updated_at_ms: self.updated_at_ms,
            },
        );
        b.finish(root, None);
        b.finished_data().to_vec()
    }

    pub fn decode(bytes: &[u8]) -> Result<Self, StorageError> {
        let t =
            flatbuffers::root::<fb::StoredStream>(bytes).map_err(|e| fb_err("StoredStream", e))?;
        let ps = t
            .producer_state()
            .map(|v| v.bytes().to_vec())
            .filter(|v| !v.is_empty());
        Ok(Self {
            stream_id: StreamId(t.stream_id()),
            stream_name: t.stream_name().unwrap_or_default().to_string(),
            replication_factor: t.replication_factor(),
            min_extent_capacity: t.min_extent_capacity(),
            max_extent_capacity: t.max_extent_capacity(),
            extent_growth_factor: t.extent_growth_factor(),
            cache_extents: t.cache_extents(),
            enable_extent_pool: t.enable_extent_pool(),
            storage_class: StorageClass::from_u8(t.storage_class()).unwrap_or(StorageClass::S3),
            timestamp_type: TimestampType::from_u8(t.timestamp_type())
                .unwrap_or(TimestampType::LogAppendTime),
            epoch: Epoch(t.epoch()),
            trim_offset: t.trim_offset(),
            next_extent_id: t.next_extent_id(),
            producer_state: ps,
            created_at_ms: t.created_at_ms(),
            updated_at_ms: t.updated_at_ms(),
        })
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ExtentRecord {
    pub stream_id: StreamId,
    pub extent_id: ExtentId,
    pub epoch: Epoch,
    pub start_offset: u64,
    pub end_offset: u64,
    pub first_timestamp_ms: u64,
    pub max_timestamp_ms: u64,
    pub state: ExtentState,
    pub s3_key: Option<String>,
    pub created_at_ms: u64,
    pub immutable_at_ms: Option<u64>,
    pub flushed_at_ms: Option<u64>,
}

impl ExtentRecord {
    pub fn to_extent_row(&self) -> ExtentRow {
        ExtentRow {
            extent_id: self.extent_id,
            stream_id: self.stream_id,
            start_offset: self.start_offset,
            end_offset: self.end_offset,
            first_timestamp_ms: self.first_timestamp_ms,
            max_timestamp_ms: self.max_timestamp_ms,
            state: self.state,
            epoch: self.epoch,
            s3_key: self.s3_key.clone(),
        }
    }

    pub fn gc_eligible_ts(&self, storage_class: StorageClass) -> Option<u64> {
        match self.state {
            ExtentState::Flushed => self.flushed_at_ms,
            ExtentState::Immutable if storage_class == StorageClass::Memory => self.immutable_at_ms,
            _ => None,
        }
    }

    pub fn encode(&self) -> Vec<u8> {
        let mut b = flatbuffers::FlatBufferBuilder::with_capacity(
            128 + self.s3_key.as_ref().map_or(0, String::len),
        );
        let key_off = self
            .s3_key
            .as_deref()
            .filter(|k| !k.is_empty())
            .map(|k| b.create_string(k));
        let root = fb::StoredExtent::create(
            &mut b,
            &fb::StoredExtentArgs {
                stream_id: self.stream_id.0,
                extent_id: self.extent_id.0,
                epoch: self.epoch.0,
                start_offset: self.start_offset,
                end_offset: self.end_offset,
                first_timestamp_ms: self.first_timestamp_ms,
                max_timestamp_ms: self.max_timestamp_ms,
                state: self.state.as_u8(),
                s3_key: key_off,
                created_at_ms: self.created_at_ms,
                has_immutable_at: self.immutable_at_ms.is_some(),
                immutable_at_ms: self.immutable_at_ms.unwrap_or(0),
                has_flushed_at: self.flushed_at_ms.is_some(),
                flushed_at_ms: self.flushed_at_ms.unwrap_or(0),
            },
        );
        b.finish(root, None);
        b.finished_data().to_vec()
    }

    pub fn decode(bytes: &[u8]) -> Result<Self, StorageError> {
        let t =
            flatbuffers::root::<fb::StoredExtent>(bytes).map_err(|e| fb_err("StoredExtent", e))?;
        let s3_key = t
            .s3_key()
            .filter(|k| !k.is_empty())
            .map(ToString::to_string);
        Ok(Self {
            stream_id: StreamId(t.stream_id()),
            extent_id: ExtentId(t.extent_id()),
            epoch: Epoch(t.epoch()),
            start_offset: t.start_offset(),
            end_offset: t.end_offset(),
            first_timestamp_ms: t.first_timestamp_ms(),
            max_timestamp_ms: t.max_timestamp_ms(),
            state: ExtentState::from_u8(t.state()).unwrap_or(ExtentState::Unspecified),
            s3_key,
            created_at_ms: t.created_at_ms(),
            immutable_at_ms: t.has_immutable_at().then(|| t.immutable_at_ms()),
            flushed_at_ms: t.has_flushed_at().then(|| t.flushed_at_ms()),
        })
    }
}

#[derive(Debug, Clone, Copy)]
pub struct HotExtentRecord {
    pub stream_id: StreamId,
    pub extent_id: ExtentId,
    pub epoch: Epoch,
    pub start_offset: u64,
    pub end_offset: u64,
    pub state: ExtentState,
    pub storage_class: StorageClass,
    pub immutable_at_ms: Option<u64>,
}

impl HotExtentRecord {
    pub fn from_extent(ext: &ExtentRecord, storage_class: StorageClass) -> Self {
        Self {
            stream_id: ext.stream_id,
            extent_id: ext.extent_id,
            epoch: ext.epoch,
            start_offset: ext.start_offset,
            end_offset: ext.end_offset,
            state: ext.state,
            storage_class,
            immutable_at_ms: ext.immutable_at_ms,
        }
    }

    pub fn encode(&self) -> Vec<u8> {
        let mut b = flatbuffers::FlatBufferBuilder::with_capacity(96);
        let root = fb::HotExtentSummary::create(
            &mut b,
            &fb::HotExtentSummaryArgs {
                stream_id: self.stream_id.0,
                extent_id: self.extent_id.0,
                epoch: self.epoch.0,
                start_offset: self.start_offset,
                end_offset: self.end_offset,
                state: self.state.as_u8(),
                storage_class: self.storage_class.as_u8(),
                has_immutable_at: self.immutable_at_ms.is_some(),
                immutable_at_ms: self.immutable_at_ms.unwrap_or(0),
            },
        );
        b.finish(root, None);
        b.finished_data().to_vec()
    }

    pub fn decode(bytes: &[u8]) -> Result<Self, StorageError> {
        let t = flatbuffers::root::<fb::HotExtentSummary>(bytes)
            .map_err(|e| fb_err("HotExtentSummary", e))?;
        Ok(Self {
            stream_id: StreamId(t.stream_id()),
            extent_id: ExtentId(t.extent_id()),
            epoch: Epoch(t.epoch()),
            start_offset: t.start_offset(),
            end_offset: t.end_offset(),
            state: ExtentState::from_u8(t.state()).unwrap_or(ExtentState::Unspecified),
            storage_class: StorageClass::from_u8(t.storage_class()).unwrap_or(StorageClass::S3),
            immutable_at_ms: t.has_immutable_at().then(|| t.immutable_at_ms()),
        })
    }
}

#[derive(Debug, Clone)]
pub struct ReplicaRecord {
    pub stream_id: StreamId,
    pub epoch: Epoch,
    pub node_addr: String,
    pub role: u8,
    pub node_incarnation: u64,
}

impl ReplicaRecord {
    pub fn to_replica_row(&self) -> StreamReplicaRow {
        StreamReplicaRow {
            stream_id: self.stream_id,
            epoch: self.epoch,
            node_addr: self.node_addr.clone(),
            role: self.role,
            node_incarnation: self.node_incarnation,
        }
    }

    pub fn encode(&self) -> Vec<u8> {
        let mut b = flatbuffers::FlatBufferBuilder::with_capacity(64 + self.node_addr.len());
        let addr_off = b.create_string(&self.node_addr);
        let root = fb::StoredReplica::create(
            &mut b,
            &fb::StoredReplicaArgs {
                stream_id: self.stream_id.0,
                epoch: self.epoch.0,
                node_addr: Some(addr_off),
                role: self.role,
                node_incarnation: self.node_incarnation,
            },
        );
        b.finish(root, None);
        b.finished_data().to_vec()
    }

    pub fn decode(bytes: &[u8]) -> Result<Self, StorageError> {
        let t = flatbuffers::root::<fb::StoredReplica>(bytes)
            .map_err(|e| fb_err("StoredReplica", e))?;
        Ok(Self {
            stream_id: StreamId(t.stream_id()),
            epoch: Epoch(t.epoch()),
            node_addr: t.node_addr().unwrap_or_default().to_string(),
            role: t.role(),
            node_incarnation: t.node_incarnation(),
        })
    }
}

#[derive(Debug, Clone)]
pub struct NodeRecord {
    pub node_id: String,
    pub addr: String,
    pub heartbeat_interval_ms: i32,
    pub last_heartbeat_ms: u64,
    pub state: NodeState,
    pub drain_mode: Option<common::types::IsolateMode>,
    pub availability_zone: String,
    pub placement_group: String,
    pub incarnation_id: u64,
    pub journal_enabled: bool,
}

impl NodeRecord {
    pub fn to_node_row(&self) -> NodeRow {
        NodeRow {
            node_id: self.node_id.clone(),
            addr: self.addr.clone(),
            heartbeat_interval_ms: self.heartbeat_interval_ms,
            state: self.state,
            drain_mode: self.drain_mode,
            availability_zone: self.availability_zone.clone(),
            placement_group: self.placement_group.clone(),
            incarnation_id: self.incarnation_id,
            journal_enabled: self.journal_enabled,
        }
    }

    pub fn encode(&self) -> Vec<u8> {
        let cap = 96
            + self.node_id.len()
            + self.addr.len()
            + self.availability_zone.len()
            + self.placement_group.len();
        let mut b = flatbuffers::FlatBufferBuilder::with_capacity(cap);
        let nid = b.create_string(&self.node_id);
        let addr = b.create_string(&self.addr);
        let az = b.create_string(&self.availability_zone);
        let pg = b.create_string(&self.placement_group);
        let root = fb::StoredNode::create(
            &mut b,
            &fb::StoredNodeArgs {
                node_id: Some(nid),
                addr: Some(addr),
                heartbeat_interval_ms: self.heartbeat_interval_ms,
                last_heartbeat_ms: self.last_heartbeat_ms,
                state: self.state.as_u8(),
                availability_zone: Some(az),
                placement_group: Some(pg),
                incarnation_id: self.incarnation_id,
                has_drain_mode: self.drain_mode.is_some(),
                drain_mode: self.drain_mode.map_or(0, |m| m.as_u8()),
                journal_enabled: self.journal_enabled,
            },
        );
        b.finish(root, None);
        b.finished_data().to_vec()
    }

    pub fn decode(bytes: &[u8]) -> Result<Self, StorageError> {
        let t = flatbuffers::root::<fb::StoredNode>(bytes).map_err(|e| fb_err("StoredNode", e))?;
        let state = NodeState::from_u8(t.state()).unwrap_or(NodeState::Unspecified);
        let drain_mode = if state == NodeState::Draining && t.has_drain_mode() {
            common::types::IsolateMode::from_u8(t.drain_mode())
        } else {
            None
        };
        Ok(Self {
            node_id: t.node_id().unwrap_or_default().to_string(),
            addr: t.addr().unwrap_or_default().to_string(),
            heartbeat_interval_ms: t.heartbeat_interval_ms(),
            last_heartbeat_ms: t.last_heartbeat_ms(),
            state,
            drain_mode,
            availability_zone: t.availability_zone().unwrap_or_default().to_string(),
            placement_group: t.placement_group().unwrap_or_default().to_string(),
            incarnation_id: t.incarnation_id(),
            journal_enabled: t.journal_enabled(),
        })
    }
}

#[derive(Debug, Clone)]
pub struct NodeMetricsRecord {
    pub node_id: String,
    pub metrics: NodeMetrics,
    pub updated_at_ms: u64,
}

impl NodeMetricsRecord {
    pub fn encode(&self) -> Vec<u8> {
        let mut b = flatbuffers::FlatBufferBuilder::with_capacity(96 + self.node_id.len());
        let nid = b.create_string(&self.node_id);
        let root = fb::StoredNodeMetrics::create(
            &mut b,
            &fb::StoredNodeMetricsArgs {
                node_id: Some(nid),
                available_memory_bytes: self.metrics.available_memory_bytes,
                total_memory_bytes: self.metrics.total_memory_bytes,
                appends_per_sec: self.metrics.appends_per_sec,
                active_extent_count: self.metrics.active_extent_count,
                bytes_written_per_sec: self.metrics.bytes_written_per_sec,
                updated_at_ms: self.updated_at_ms,
            },
        );
        b.finish(root, None);
        b.finished_data().to_vec()
    }

    pub fn decode(bytes: &[u8]) -> Result<Self, StorageError> {
        let t = flatbuffers::root::<fb::StoredNodeMetrics>(bytes)
            .map_err(|e| fb_err("StoredNodeMetrics", e))?;
        Ok(Self {
            node_id: t.node_id().unwrap_or_default().to_string(),
            metrics: NodeMetrics {
                available_memory_bytes: t.available_memory_bytes(),
                total_memory_bytes: t.total_memory_bytes(),
                appends_per_sec: t.appends_per_sec(),
                active_extent_count: t.active_extent_count(),
                bytes_written_per_sec: t.bytes_written_per_sec(),
            },
            updated_at_ms: t.updated_at_ms(),
        })
    }
}

#[derive(Debug, Clone)]
pub struct TransitionRecord {
    pub id: u64,
    pub stream_id: StreamId,
    pub epoch: Epoch,
    pub kind: TransitionKind,
    pub prev_extent_id: Option<ExtentId>,
    pub prev_start_offset: Option<u64>,
    pub prev_end_offset: Option<u64>,
    pub new_extent_id: Option<ExtentId>,
    pub activation: ActivationState,
    pub phase2: Phase2State,
    pub register_attempts: u32,
    pub phase2_attempts: u32,
    pub last_error: Option<String>,
    pub owner: Option<String>,
    pub version: u32,
    pub activation_version: u32,
    pub phase2_version: u32,
    pub lease_updated_at_ms: u64,
    pub created_at_ms: u64,
    pub updated_at_ms: u64,
}

impl TransitionRecord {
    pub fn is_terminal(&self) -> bool {
        matches!(
            self.activation,
            ActivationState::Ready | ActivationState::Superseded | ActivationState::NotApplicable
        ) && matches!(
            self.phase2,
            Phase2State::Committed | Phase2State::NotApplicable
        )
    }

    pub fn to_row(&self, now_ms: u64) -> EpochTransitionRow {
        let updated_age_ms = now_ms.saturating_sub(self.updated_at_ms) as i64;
        let created_age_ms = now_ms.saturating_sub(self.created_at_ms) as i64;
        let lease_age_ms = now_ms.saturating_sub(self.lease_updated_at_ms) as i64;
        EpochTransitionRow {
            id: self.id,
            stream_id: self.stream_id,
            epoch: self.epoch,
            kind: self.kind,
            prev_extent_id: self.prev_extent_id,
            prev_start_offset: self.prev_start_offset,
            prev_end_offset: self.prev_end_offset,
            new_extent_id: self.new_extent_id,
            activation: self.activation,
            phase2: self.phase2,
            register_attempts: self.register_attempts,
            phase2_attempts: self.phase2_attempts,
            last_error: self.last_error.clone(),
            owner: self.owner.clone(),
            version: self.version,
            activation_version: self.activation_version,
            phase2_version: self.phase2_version,
            updated_age_secs: updated_age_ms / 1000,
            updated_age_ms,
            created_age_ms,
            lease_age_ms,
        }
    }

    pub fn encode(&self) -> Vec<u8> {
        let cap = 160
            + self.last_error.as_ref().map_or(0, String::len)
            + self.owner.as_ref().map_or(0, String::len);
        let mut b = flatbuffers::FlatBufferBuilder::with_capacity(cap);
        let err_off = self.last_error.as_deref().map(|s| b.create_string(s));
        let owner_off = self.owner.as_deref().map(|s| b.create_string(s));
        let root = fb::StoredEpochTransition::create(
            &mut b,
            &fb::StoredEpochTransitionArgs {
                id: self.id,
                stream_id: self.stream_id.0,
                epoch: self.epoch.0,
                kind: self.kind.as_u8(),
                has_prev_extent_id: self.prev_extent_id.is_some(),
                prev_extent_id: self.prev_extent_id.map_or(0, |e| e.0),
                has_prev_start_offset: self.prev_start_offset.is_some(),
                prev_start_offset: self.prev_start_offset.unwrap_or(0),
                has_prev_end_offset: self.prev_end_offset.is_some(),
                prev_end_offset: self.prev_end_offset.unwrap_or(0),
                has_new_extent_id: self.new_extent_id.is_some(),
                new_extent_id: self.new_extent_id.map_or(0, |e| e.0),
                activation_state: self.activation.as_u8(),
                phase2_state: self.phase2.as_u8(),
                register_attempts: self.register_attempts,
                phase2_attempts: self.phase2_attempts,
                last_error: err_off,
                owner: owner_off,
                version: self.version,
                activation_version: self.activation_version,
                phase2_version: self.phase2_version,
                lease_updated_at_ms: self.lease_updated_at_ms,
                created_at_ms: self.created_at_ms,
                updated_at_ms: self.updated_at_ms,
            },
        );
        b.finish(root, None);
        b.finished_data().to_vec()
    }

    pub fn decode(bytes: &[u8]) -> Result<Self, StorageError> {
        let t = flatbuffers::root::<fb::StoredEpochTransition>(bytes)
            .map_err(|e| fb_err("StoredEpochTransition", e))?;
        let kind = TransitionKind::from_u8(t.kind()).ok_or_else(|| {
            InternalSnafu {
                message: format!("unknown StoredEpochTransition kind {}", t.kind()),
            }
            .build()
        })?;
        let activation = ActivationState::from_u8(t.activation_state()).ok_or_else(|| {
            InternalSnafu {
                message: format!(
                    "unknown StoredEpochTransition activation_state {}",
                    t.activation_state()
                ),
            }
            .build()
        })?;
        let phase2 = Phase2State::from_u8(t.phase2_state()).ok_or_else(|| {
            InternalSnafu {
                message: format!(
                    "unknown StoredEpochTransition phase2_state {}",
                    t.phase2_state()
                ),
            }
            .build()
        })?;
        Ok(Self {
            id: t.id(),
            stream_id: StreamId(t.stream_id()),
            epoch: Epoch(t.epoch()),
            kind,
            prev_extent_id: t.has_prev_extent_id().then(|| ExtentId(t.prev_extent_id())),
            prev_start_offset: t.has_prev_start_offset().then(|| t.prev_start_offset()),
            prev_end_offset: t.has_prev_end_offset().then(|| t.prev_end_offset()),
            new_extent_id: t.has_new_extent_id().then(|| ExtentId(t.new_extent_id())),
            activation,
            phase2,
            register_attempts: t.register_attempts(),
            phase2_attempts: t.phase2_attempts(),
            last_error: t.last_error().map(ToString::to_string),
            owner: t.owner().map(ToString::to_string),
            version: t.version(),
            activation_version: t.activation_version(),
            phase2_version: t.phase2_version(),
            lease_updated_at_ms: t.lease_updated_at_ms(),
            created_at_ms: t.created_at_ms(),
            updated_at_ms: t.updated_at_ms(),
        })
    }
}

#[derive(Debug, Clone)]
pub struct TransitionEventRecord {
    pub id: u64,
    pub stream_id: StreamId,
    pub epoch: Epoch,
    pub kind: TransitionKind,
    pub axis: TransitionAxis,
    pub from_state: u8,
    pub to_state: u8,
    pub reason: Option<String>,
    pub actor: Option<String>,
    pub created_at_ms: u64,
}

impl TransitionEventRecord {
    pub fn to_row(&self, now_ms: u64) -> EpochTransitionEventRow {
        EpochTransitionEventRow {
            axis: self.axis,
            from_state: self.from_state,
            to_state: self.to_state,
            reason: self.reason.clone(),
            actor: self.actor.clone(),
            created_age_secs: (now_ms.saturating_sub(self.created_at_ms) / 1000) as i64,
        }
    }

    pub fn encode(&self) -> Vec<u8> {
        let cap = 96
            + self.reason.as_ref().map_or(0, String::len)
            + self.actor.as_ref().map_or(0, String::len);
        let mut b = flatbuffers::FlatBufferBuilder::with_capacity(cap);
        let reason_off = self.reason.as_deref().map(|s| b.create_string(s));
        let actor_off = self.actor.as_deref().map(|s| b.create_string(s));
        let root = fb::StoredTransitionEvent::create(
            &mut b,
            &fb::StoredTransitionEventArgs {
                id: self.id,
                stream_id: self.stream_id.0,
                epoch: self.epoch.0,
                kind: self.kind.as_u8(),
                axis: self.axis.as_u8(),
                from_state: self.from_state,
                to_state: self.to_state,
                reason: reason_off,
                actor: actor_off,
                created_at_ms: self.created_at_ms,
            },
        );
        b.finish(root, None);
        b.finished_data().to_vec()
    }

    pub fn decode(bytes: &[u8]) -> Result<Self, StorageError> {
        let t = flatbuffers::root::<fb::StoredTransitionEvent>(bytes)
            .map_err(|e| fb_err("StoredTransitionEvent", e))?;
        let kind = TransitionKind::from_u8(t.kind()).ok_or_else(|| {
            InternalSnafu {
                message: format!("unknown StoredTransitionEvent kind {}", t.kind()),
            }
            .build()
        })?;
        let axis = TransitionAxis::from_u8(t.axis()).ok_or_else(|| {
            InternalSnafu {
                message: format!("unknown StoredTransitionEvent axis {}", t.axis()),
            }
            .build()
        })?;
        Ok(Self {
            id: t.id(),
            stream_id: StreamId(t.stream_id()),
            epoch: Epoch(t.epoch()),
            kind,
            axis,
            from_state: t.from_state(),
            to_state: t.to_state(),
            reason: t.reason().map(ToString::to_string),
            actor: t.actor().map(ToString::to_string),
            created_at_ms: t.created_at_ms(),
        })
    }
}

#[cfg(test)]
mod tests {
    use common::config::{RocksDbCompression, RocksDbConfig, RocksDbLogLevel, RocksDbStatsLevel};
    use tempfile::TempDir;

    use super::*;

    #[test]
    fn open_rocksdb_with_config_applies_custom_logging_stats_compression_and_cache() {
        let dir = TempDir::new().expect("tempdir");
        let log_dir = dir.path().join("custom-logs");
        let cfg = RocksDbConfig {
            write_buffer_size_bytes: 4 * 1024 * 1024,
            raft_log_write_buffer_size_bytes: 8 * 1024 * 1024,
            db_write_buffer_size_bytes: 32 * 1024 * 1024,
            block_cache_size_bytes: 8 * 1024 * 1024,
            bloom_filter_bits_per_key: 10.0,
            compression: RocksDbCompression::Zstd,
            bottommost_compression: RocksDbCompression::None,
            log_level: RocksDbLogLevel::Warn,
            db_log_dir: log_dir.to_string_lossy().to_string(),
            max_log_file_size_bytes: 1024 * 1024,
            keep_log_file_num: 3,
            enable_statistics: true,
            stats_level: RocksDbStatsLevel::All,
            stats_dump_period_sec: 0,
            ..Default::default()
        };
        let opened =
            open_rocksdb_with_config(&dir.path().join("db"), &cfg).expect("open custom rocksdb");
        opened
            .db
            .put_cf(cf(&opened.db, CF_STREAMS), b"k1", b"v1")
            .unwrap();
        assert_eq!(
            opened
                .db
                .get_cf(cf(&opened.db, CF_STREAMS), b"k1")
                .unwrap()
                .as_deref(),
            Some(&b"v1"[..])
        );
        assert!(
            opened.db_options.get_statistics().is_some(),
            "statistics string must be populated when enable_statistics = true"
        );
        assert!(
            std::fs::read_dir(&log_dir)
                .expect("custom db_log_dir must exist")
                .count()
                > 0,
            "RocksDB must emit LOG file inside configured db_log_dir"
        );

        // Disabled statistics + disabled block cache + no bloom filter + no compression.
        let dir2 = TempDir::new().expect("tempdir 2");
        let cfg_off = RocksDbConfig {
            block_cache_size_bytes: 0,
            bloom_filter_bits_per_key: 0.0,
            compression: RocksDbCompression::None,
            bottommost_compression: RocksDbCompression::None,
            enable_statistics: false,
            ..Default::default()
        };
        let opened2 =
            open_rocksdb_with_config(dir2.path(), &cfg_off).expect("open stats-disabled rocksdb");
        assert!(
            opened2.db_options.get_statistics().is_none(),
            "statistics must be None when enable_statistics = false"
        );

        // Invalid config fails fast with InvalidInput.
        let bad = RocksDbConfig {
            write_buffer_size_bytes: 0,
            ..Default::default()
        };
        let err = open_rocksdb_with_config(&dir.path().join("bad"), &bad)
            .err()
            .expect("invalid config must fail");
        assert_eq!(err.kind(), std::io::ErrorKind::InvalidInput);
    }
}
