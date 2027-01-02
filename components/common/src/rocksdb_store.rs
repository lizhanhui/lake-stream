//! Common RocksDB options for independent metadata stores. Each caller owns its schema.
//! Compiled privately only inside the two metadata manager crates (`stream-manager`, `partition-manager`).
use common::config::{RocksDbCompression, RocksDbConfig, RocksDbLogLevel, RocksDbStatsLevel};
use rocksdb::statistics::StatsLevel;
use rocksdb::{
    BlockBasedOptions, Cache, ColumnFamilyDescriptor, DB, DBCompressionType, LogLevel, Options,
};
use std::{io, path::Path, sync::Arc};

/// Opened RocksDB instance paired with its root `Options` handle (retained so
/// live RocksDB statistics tickers remain queryable when enabled).
pub struct OpenedRocksDb {
    pub db: Arc<DB>,
    #[allow(dead_code)]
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
pub fn open_rocksdb(
    data_dir: &Path,
    cfg: &RocksDbConfig,
    families: &[&str],
    raft_log_family: Option<&str>,
) -> io::Result<OpenedRocksDb> {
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

    // One shared LRU block cache across all column families.
    let shared_cache =
        (cfg.block_cache_size_bytes > 0).then(|| Cache::new_lru_cache(cfg.block_cache_size_bytes));

    let cf_descriptors: Vec<ColumnFamilyDescriptor> = families
        .iter()
        .map(|name| {
            let mut opts = Options::default();
            let wb_size = if Some(*name) == raft_log_family {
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
