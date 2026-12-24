use serde::{Deserialize, Serialize};

/// RocksDB internal `LOG` verbosity level.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum RocksDbLogLevel {
    Debug,
    #[default]
    Info,
    Warn,
    Error,
    Fatal,
    Header,
}

/// RocksDB statistics collection granularity (maps to `rocksdb::statistics::StatsLevel`).
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum RocksDbStatsLevel {
    DisableAll,
    ExceptHistogramOrTimers,
    ExceptTimers,
    #[default]
    ExceptDetailedTimers,
    ExceptTimeForMutex,
    All,
}

/// RocksDB SST compression algorithm (restricted to codecs compiled into the workspace).
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum RocksDbCompression {
    None,
    #[default]
    Lz4,
    Zstd,
}

/// RocksDB tuning shared by StreamManager and Partition Manager in Raft mode.
///
/// Defaults are sized for LakeStream's 14-CF embedded Raft+RocksDB layout inside
/// a 2-CPU / 4 GiB `StreamManager` pod handling 40,000+ streams, synchronous WAL
/// appends, and point + prefix-scan metadata queries.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct RocksDbConfig {
    // ── Memtable & write buffer budget ──
    /// Per-CF memtable size in bytes for domain/index CFs. Default: 16 MiB.
    pub write_buffer_size_bytes: usize,
    /// Memtable size in bytes for the high-churn `raft_logs` CF. Default: 32 MiB.
    pub raft_log_write_buffer_size_bytes: usize,
    /// Maximum number of memtables (active + immutable) per CF. Default: 3.
    pub max_write_buffer_number: i32,
    /// Minimum immutable memtables merged before flushing to L0. Default: 1.
    pub min_write_buffer_number_to_merge: i32,
    /// Hard total memtable RAM cap across all CFs (`0` = disabled). Default: 256 MiB.
    pub db_write_buffer_size_bytes: usize,

    // ── Shared block cache & SST read tuning ──
    /// Shared LRU block cache size across all CFs (`0` = disabled). Default: 256 MiB.
    pub block_cache_size_bytes: usize,
    /// Uncompressed SST data block size in bytes. Default: 16 KiB.
    pub block_size_bytes: usize,
    /// Bloom filter bits per key (`<= 0.0` disables). Default: 10.0 (~1% FP rate).
    pub bloom_filter_bits_per_key: f64,
    /// Cache SST index and filter blocks in the shared block cache. Default: true.
    pub cache_index_and_filter_blocks: bool,
    /// Pin L0 filter and index blocks in the shared block cache. Default: true.
    pub pin_l0_filter_and_index_blocks_in_cache: bool,

    // ── Compaction, compression & I/O smoothing ──
    /// Compression for L0..L(n-1) SST files (`none`, `lz4`, `zstd`). Default: `lz4`.
    pub compression: RocksDbCompression,
    /// Compression for the bottommost SST level (`none`, `lz4`, `zstd`). Default: `zstd`.
    pub bottommost_compression: RocksDbCompression,
    /// Maximum concurrent background flush + compaction jobs. Default: 4.
    pub max_background_jobs: i32,
    /// Maximum open SST file descriptors (`-1` = unlimited). Default: 512.
    pub max_open_files: i32,
    /// Number of L0 files triggering compaction. Default: 4.
    pub level_zero_file_num_compaction_trigger: i32,
    /// Target L1 SST file size in bytes. Default: 32 MiB.
    pub target_file_size_base_bytes: u64,
    /// Total L1 base size in bytes. Default: 128 MiB.
    pub max_bytes_for_level_base_bytes: u64,
    /// Maximum total WAL size in bytes before forcing idle CF flushes (`0` = auto). Default: 256 MiB.
    pub max_total_wal_size_bytes: u64,
    /// Incremental OS page-cache writeback granularity for SST files (`0` = disabled). Default: 1 MiB.
    pub bytes_per_sync: u64,
    /// Incremental OS page-cache writeback granularity for WAL files (`0` = disabled). Default: 0.
    pub wal_bytes_per_sync: u64,

    // ── Logging & log rotation ──
    /// RocksDB internal `LOG` verbosity (`debug`, `info`, `warn`, `error`, `fatal`, `header`).
    /// Default: `info`.
    pub log_level: RocksDbLogLevel,
    /// Optional directory for RocksDB `LOG` files (empty uses `raft_data_dir`).
    pub db_log_dir: String,
    /// Maximum size in bytes of each RocksDB `LOG` file before rotation (`0` = unbounded). Default: 16 MiB.
    pub max_log_file_size_bytes: usize,
    /// Maximum number of rotated RocksDB `LOG` files to retain. Default: 5.
    pub keep_log_file_num: usize,
    /// Time-based `LOG` rotation interval in seconds (`0` = disabled). Default: 0.
    pub log_file_time_to_roll_secs: usize,

    // ── Statistics ──
    /// Enable RocksDB statistics collection. SM also exports `sm_rocksdb_*` on `/metrics` & OTLP.
    /// Default: true.
    pub enable_statistics: bool,
    /// Statistics granularity when `enable_statistics = true`. Default: `except_detailed_timers`.
    pub stats_level: RocksDbStatsLevel,
    /// Periodic interval (seconds) to dump RocksDB stats to `LOG` (`0` = disabled). Default: 600.
    pub stats_dump_period_sec: u32,
    /// Periodic interval (seconds) to persist RocksDB stats into hidden CF (`0` = disabled). Default: 0.
    pub stats_persist_period_sec: u32,
}

impl Default for RocksDbConfig {
    fn default() -> Self {
        Self {
            write_buffer_size_bytes: 16 * 1024 * 1024,
            raft_log_write_buffer_size_bytes: 32 * 1024 * 1024,
            max_write_buffer_number: 3,
            min_write_buffer_number_to_merge: 1,
            db_write_buffer_size_bytes: 256 * 1024 * 1024,
            block_cache_size_bytes: 256 * 1024 * 1024,
            block_size_bytes: 16 * 1024,
            bloom_filter_bits_per_key: 10.0,
            cache_index_and_filter_blocks: true,
            pin_l0_filter_and_index_blocks_in_cache: true,
            compression: RocksDbCompression::Lz4,
            bottommost_compression: RocksDbCompression::Zstd,
            max_background_jobs: 4,
            max_open_files: 512,
            level_zero_file_num_compaction_trigger: 4,
            target_file_size_base_bytes: 32 * 1024 * 1024,
            max_bytes_for_level_base_bytes: 128 * 1024 * 1024,
            max_total_wal_size_bytes: 256 * 1024 * 1024,
            bytes_per_sync: 1024 * 1024,
            wal_bytes_per_sync: 0,
            log_level: RocksDbLogLevel::Info,
            db_log_dir: String::new(),
            max_log_file_size_bytes: 16 * 1024 * 1024,
            keep_log_file_num: 5,
            log_file_time_to_roll_secs: 0,
            enable_statistics: true,
            stats_level: RocksDbStatsLevel::ExceptDetailedTimers,
            stats_dump_period_sec: 600,
            stats_persist_period_sec: 0,
        }
    }
}

impl RocksDbConfig {
    /// Validate RocksDB tuning bounds before opening the database.
    pub fn validate(&self) -> Result<(), String> {
        if self.write_buffer_size_bytes == 0 {
            return Err("rocksdb.write_buffer_size_bytes must be > 0".to_string());
        }
        if self.raft_log_write_buffer_size_bytes == 0 {
            return Err("rocksdb.raft_log_write_buffer_size_bytes must be > 0".to_string());
        }
        if self.max_write_buffer_number < 1 {
            return Err("rocksdb.max_write_buffer_number must be >= 1".to_string());
        }
        if self.min_write_buffer_number_to_merge < 1
            || self.min_write_buffer_number_to_merge > self.max_write_buffer_number
        {
            return Err(format!(
                "rocksdb.min_write_buffer_number_to_merge ({}) must be in 1..={}",
                self.min_write_buffer_number_to_merge, self.max_write_buffer_number
            ));
        }
        if self.block_size_bytes == 0 {
            return Err("rocksdb.block_size_bytes must be > 0".to_string());
        }
        if !self.bloom_filter_bits_per_key.is_finite() || self.bloom_filter_bits_per_key < 0.0 {
            return Err("rocksdb.bloom_filter_bits_per_key must be finite and >= 0.0".to_string());
        }
        if self.max_background_jobs < 1 {
            return Err("rocksdb.max_background_jobs must be >= 1".to_string());
        }
        if self.level_zero_file_num_compaction_trigger < 1 {
            return Err("rocksdb.level_zero_file_num_compaction_trigger must be >= 1".to_string());
        }
        if self.target_file_size_base_bytes == 0 {
            return Err("rocksdb.target_file_size_base_bytes must be > 0".to_string());
        }
        if self.max_bytes_for_level_base_bytes == 0 {
            return Err("rocksdb.max_bytes_for_level_base_bytes must be > 0".to_string());
        }
        if self.keep_log_file_num == 0 {
            return Err("rocksdb.keep_log_file_num must be >= 1".to_string());
        }
        Ok(())
    }
}
