# StreamManager RocksDB Tuning Configuration

## 1. Motivation

`StreamManager`'s embedded OpenRaft + RocksDB metadata backend (`components/stream-manager/src/metadata/raft/schema.rs`) currently opens a single 14-Column-Family `rocksdb::DB` with RocksDB's unconfigured defaults (only `create_if_missing`, `create_missing_column_families`, and `LZ4` compression are set). In production deployments (e.g., 2 CPU / 4 GiB `StreamManager` pods serving `40,000+` streams), unconfigured defaults have important drawbacks:

- **Memtable over-allocation:** RocksDB defaults to `64 MiB` per CF x `2` buffers x `14` CFs = up to `1.8 GiB` of memtables with no global `db_write_buffer_size` cap.
- **Fragmented block caches:** Each of the 14 CFs creates its own independent `8 MiB` LRU block cache instead of sharing one unified cache, wasting RAM on tiny metadata CFs (`raft_metadata`, `cf_nodes`) while starving `cf_extents`.
- **Unbounded WAL & `LOG` retention:** `max_total_wal_size = 0` allows idle CFs to pin old WAL files indefinitely, and `max_log_file_size = 0` / `keep_log_file_num = 1000` lets RocksDB `LOG` files grow unbounded inside `raft_data_dir`.
- **No runtime visibility:** RocksDB statistics are disabled, leaving block cache hit rates, flush/compaction write amplification, write stalls, and memtable/SST memory usage invisible on `/metrics` and OTLP.

This plan introduces a nested `[rocksdb]` (`RocksDbConfig`) section on `StreamManagerConfig` with workload-tuned defaults, wires every DB/CF/BlockCache/logging/statistics option into `open_rocksdb_with_config`, and exports key RocksDB metrics on StreamManager's Prometheus `/metrics` and OTLP endpoints when statistics are enabled.

## 2. Architecture & Data Flow

```mermaid
flowchart LR
    Toml["conf/stream-manager.toml ([rocksdb])"] --> Cfg["RocksDbConfig (common/src/config.rs)"]
    Cfg --> Open["open_rocksdb_with_config (raft/schema.rs)"]
    Open --> SharedCache["Shared LRU Block Cache (256 MiB)"]
    Open --> DbOpts["DB Options (WAL cap, bg jobs, log rotation, statistics)"]
    Open --> CfOpts["14 CF Descriptors (16 MiB memtable, 32 MiB raft_logs, LZ4/Zstd, 10-bit Bloom)"]
    DbOpts -->|"Arc<Options> (Send+Sync)"| Backend["RaftMetadataBackend (raft/mod.rs)"]
    Backend -->|"Ticker counters + CF properties"| Metrics["StreamManagerMetrics (/metrics + OTLP)"]
```

## 3. `RocksDbConfig` & Workload-Tuned Defaults

Add `RocksDbConfig` (with `#[serde(default)]`) and helper enums (`RocksDbLogLevel`, `RocksDbStatsLevel`, `RocksDbCompression`) to [`components/common/src/config.rs`](../../components/common/src/config.rs), mounted as `pub rocksdb: RocksDbConfig` on `StreamManagerConfig` (rendered in `Debug` and documented under `[rocksdb]` in [`conf/stream-manager.toml`](../../conf/stream-manager.toml)).

Defaults are sized for StreamManager's 14-CF embedded Raft store inside a 2-CPU / 4 GiB pod handling `40,000+` streams, sync WAL writes (`RocksLogStore::append` + `RocksStateMachine::apply`), and point + prefix-scan metadata reads:

### Memtable & Write Buffer Budget
- `write_buffer_size_bytes: usize` = `16 * 1024 * 1024` (16 MiB per domain CF)
- `raft_log_write_buffer_size_bytes: usize` = `32 * 1024 * 1024` (32 MiB for high-churn `raft_logs` CF)
- `max_write_buffer_number: i32` = `3`
- `min_write_buffer_number_to_merge: i32` = `1`
- `db_write_buffer_size_bytes: usize` = `256 * 1024 * 1024` (256 MiB hard cap across all 14 CFs)

### Shared Block Cache & SST Point/Prefix Read Tuning
- `block_cache_size_bytes: usize` = `256 * 1024 * 1024` (single shared 256 MiB LRU cache across all 14 CFs; `0` disables)
- `block_size_bytes: usize` = `16 * 1024` (16 KiB SST blocks balancing point lookups and `cf_extents` prefix scans)
- `bloom_filter_bits_per_key: f64` = `10.0` (~1% false positive rate; `<= 0.0` disables)
- `cache_index_and_filter_blocks: bool` = `true`
- `pin_l0_filter_and_index_blocks_in_cache: bool` = `true`

### Compaction, Compression & I/O Smoothing
- `compression: RocksDbCompression` = `Lz4` (`none`, `lz4`, `zstd` — strictly matching enabled `rocksdb` features in [`Cargo.toml`](../../Cargo.toml))
- `bottommost_compression: RocksDbCompression` = `Zstd` (high compression ratio on aged `cf_extents` / `cf_transition_events` without hurting L0 write latency)
- `max_background_jobs: i32` = `4` (flush + compaction concurrency without stalling sync WAL commits)
- `max_open_files: i32` = `512` (bounded FD footprint; `-1` for unlimited)
- `level_zero_file_num_compaction_trigger: i32` = `4`
- `target_file_size_base_bytes: u64` = `32 * 1024 * 1024` (32 MiB L1 SST target)
- `max_bytes_for_level_base_bytes: u64` = `128 * 1024 * 1024` (128 MiB L1 base)
- `max_total_wal_size_bytes: u64` = `256 * 1024 * 1024` (256 MiB WAL cap, preventing low-traffic CFs from pinning old WAL files)
- `bytes_per_sync: u64` = `1024 * 1024` (1 MiB background SST sync smoothing)
- `wal_bytes_per_sync: u64` = `0` (Raft `append` and `apply` already issue explicit WAL fsyncs)

### Logging & Log Rotation
- `log_level: RocksDbLogLevel` = `Info` (`debug`, `info`, `warn`, `error`, `fatal`, `header`)
- `db_log_dir: String` = `""` (empty uses `raft_data_dir`)
- `max_log_file_size_bytes: usize` = `16 * 1024 * 1024` (16 MiB per rotated `LOG` file)
- `keep_log_file_num: usize` = `5`
- `log_file_time_to_roll_secs: usize` = `0`

### Statistics
- `enable_statistics: bool` = `true`
- `stats_level: RocksDbStatsLevel` = `ExceptDetailedTimers` (`disable_all`, `except_histogram_or_timers`, `except_timers`, `except_detailed_timers`, `except_time_for_mutex`, `all`) — low overhead while collecting cache, flush, compaction, WAL sync, and stall tickers
- `stats_dump_period_sec: u32` = `600` (10 min periodic `LOG` dump; `0` disables)
- `stats_persist_period_sec: u32` = `0` (`0` disables persisting stats into hidden CF)

### Validation
Add `RocksDbConfig::validate(&self) -> Result<(), String>` rejecting invalid bounds:
- `write_buffer_size_bytes == 0` or `raft_log_write_buffer_size_bytes == 0`
- `max_write_buffer_number < 1`
- `min_write_buffer_number_to_merge < 1` or `min_write_buffer_number_to_merge > max_write_buffer_number`
- `max_background_jobs < 1`
- `level_zero_file_num_compaction_trigger < 1`
- `block_size_bytes == 0`
- `keep_log_file_num == 0`
- `bloom_filter_bits_per_key.is_nan()` or `bloom_filter_bits_per_key < 0.0`

## 4. Wiring `open_rocksdb_with_config`

In [`components/stream-manager/src/metadata/raft/schema.rs`](../../components/stream-manager/src/metadata/raft/schema.rs):

- Add `pub struct OpenedRocksDb { pub db: Arc<DB>, pub db_options: Arc<Options> }` so `db_options` (which is `Send + Sync` in `rocksdb 0.25`) stays alive for runtime `get_ticker_count` / `get_statistics` queries.
- Add `pub fn open_rocksdb_with_config(data_dir: &Path, cfg: &RocksDbConfig) -> io::Result<OpenedRocksDb>` and keep `pub fn open_rocksdb(data_dir: &Path) -> io::Result<Arc<DB>>` delegating with `&RocksDbConfig::default()` so existing storage-suite tests continue working unchanged.
- Build one shared `rocksdb::Cache::new_lru_cache(cfg.block_cache_size_bytes)` (when `> 0`) and configure `BlockBasedOptions` (shared cache, `block_size`, `bloom_filter`, `cache_index_and_filter_blocks`, `pin_l0_filter_and_index_blocks_in_cache`) on every CF descriptor.
- Apply DB-level options (`db_write_buffer_size`, `max_background_jobs`, `max_open_files`, `max_total_wal_size`, `bytes_per_sync`, `wal_bytes_per_sync`, `log_level`, `db_log_dir` with `create_dir_all` when non-empty, `max_log_file_size`, `keep_log_file_num`, `log_file_time_to_roll`, `enable_statistics`, `set_statistics_level`, `stats_dump_period_sec`, `stats_persist_period_sec`) and CF-level options (`write_buffer_size` using `raft_log_write_buffer_size_bytes` for `CF_RAFT_LOGS`, `max_write_buffer_number`, `min_write_buffer_number_to_merge`, `compression_type`, `bottommost_compression_type`, `level_zero_file_num_compaction_trigger`, `target_file_size_base`, `max_bytes_for_level_base`).
- In [`components/stream-manager/src/metadata/raft/mod.rs`](../../components/stream-manager/src/metadata/raft/mod.rs): validate `config.rocksdb.validate()` inside `RaftMetadataBackend::start`, open via `open_rocksdb_with_config`, and retain `db_options: Arc<Options>` + `statistics_enabled: bool` on `RaftMetadataBackend`.

## 5. Prometheus `/metrics` & OTLP Export

- Add `RocksDbMetricsSnapshot` in [`components/stream-manager/src/metrics.rs`](../../components/stream-manager/src/metrics.rs) cached behind `parking_lot::Mutex<Option<RocksDbMetricsSnapshot>>`, refreshed on `/metrics` scrape in [`components/stream-manager/src/lib.rs`](../../components/stream-manager/src/lib.rs) and periodically in [`components/stream-manager/src/heartbeat_checker.rs`](../../components/stream-manager/src/heartbeat_checker.rs) for non-blocking OTLP export.
- Implement `RaftMetadataBackend::rocksdb_metrics_snapshot(&self) -> Option<RocksDbMetricsSnapshot>` in [`components/stream-manager/src/metadata/raft/mod.rs`](../../components/stream-manager/src/metadata/raft/mod.rs) when `statistics_enabled`:
  - Tickers via `self.db_options.get_ticker_count(Ticker::*)`: `BlockCacheHit`, `BlockCacheMiss`, `BytesWritten`, `BytesRead`, `FlushWriteBytes`, `CompactReadBytes`, `CompactWriteBytes`, `WalFileSynced`, `StallMicros`.
  - Live size gauges summed across `ALL_CFS` via `db.property_int_value_cf(cf, ...)`: `rocksdb.cur-size-all-mem-tables` (`memtable_bytes`), `rocksdb.live-sst-files-size` (`live_sst_bytes`), and `rocksdb.estimate-num-keys` (`estimated_keys`).
- Render Prometheus metric families in `StreamManagerMetrics::render_prometheus` (emitted only when `Some(snap)` — omitted cleanly in MySQL mode or when `enable_statistics = false`):
  - `sm_rocksdb_block_cache_hits_total`, `sm_rocksdb_block_cache_misses_total`
  - `sm_rocksdb_bytes_written_total`, `sm_rocksdb_bytes_read_total`
  - `sm_rocksdb_flush_write_bytes_total`, `sm_rocksdb_compact_read_bytes_total`, `sm_rocksdb_compact_write_bytes_total`
  - `sm_rocksdb_wal_synced_total`, `sm_rocksdb_stall_micros_total`
  - `sm_rocksdb_memtable_bytes`, `sm_rocksdb_live_sst_bytes`, `sm_rocksdb_estimated_keys`
- Register matching `sm.rocksdb.*` OTLP observable counters/gauges in `init_otlp_metrics`.

## 6. Verification Plan

- Unit tests in [`components/common/src/config.rs`](../../components/common/src/config.rs): TOML parsing of full and partial `[rocksdb]` tables, default values, and `RocksDbConfig::validate()` rejecting invalid bounds.
- Unit tests in [`components/stream-manager/src/metadata/raft/schema.rs`](../../components/stream-manager/src/metadata/raft/schema.rs): opening RocksDB with custom `RocksDbConfig` (custom `db_log_dir`, `enable_statistics = true/false`, `lz4`/`zstd`/`none` compression, custom memtable/cache sizes) and verifying `db_options.get_statistics()` populates when enabled and returns `None` when disabled.
- Metrics & end-to-end tests in [`components/stream-manager/src/metrics.rs`](../../components/stream-manager/src/metrics.rs) and [`tests/raft_multi_sm_failover.rs`](../../tests/raft_multi_sm_failover.rs): assert `/metrics` on a Raft SM exposes `sm_rocksdb_block_cache_hits_total` and `sm_rocksdb_memtable_bytes` when `enable_statistics = true`.
- Full checks: `cargo fmt --all -- --check`, `cargo clippy --locked --workspace --all-targets -- -D warnings`, `cargo test --locked -p common --lib`, `cargo test --locked -p stream-manager`, and `cargo test --locked --test raft_multi_sm_failover`.
