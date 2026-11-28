# Pre-Production Blocking Issues & Operational Gaps

Tracked discrepancies between `docs/design.md` and the current implementation to resolve before rolling Lake Stream to production.

---

## High Priority (Production Blockers)

### 1. Stateless S3 Cold Reads Fail After ExtentNode Restart or Replica Replacement
- **Status:** Resolved
- **Files:**
  - `components/common/src/types.rs` (`ExtentInfo::s3_key`)
  - `components/rpc/flatbuffers/protocol.fbs` (`Read.s3_key`) & `components/rpc/src/payload.rs` (`ExtentInfo` wire codec)
  - `components/stream-manager/src/metadata.rs` (`ExtentRow::s3_key`, `seek_extent` live-node fallback for `Flushed` extents)
  - `components/extent-node/src/s3_reader.rs` (`S3ReadCache::read_extent_by_key`)
  - `components/extent-node/src/store/read.rs` (`handle_read` stateless S3 cold path)
  - `components/extent-node/src/stream.rs` (bounded `evicted_extents` fallback)
  - `components/client/src/lib.rs` (`StreamClient::read_with_s3_key`, `ClusterClient::read`)
  - `tests/s3_flush_integration.rs` (`cold_read_succeeds_after_all_original_replicas_replaced`)
- **Resolution:**
  - Persisted `extent.s3_key` is now selected and returned in `ExtentInfo` across `describe_stream`, `describe_extent`, and `seek`.
  - When `seek_extent` resolves a `Flushed` extent whose historical replicas are all dead/replaced, it appends currently alive ExtentNodes so `ClusterClient::read` routes the cold read to live nodes.
  - `Read` frames carry an optional FlatBuffers `s3_key` field; `ExtentNodeStore::handle_read` serves cold reads statelessly via `S3ReadCache::read_extent_by_key` even when `stream_id` is absent from local memory (e.g. restarted or brand-new replacement EN).
  - The local `evicted_extents` fallback map is now bounded to `1024` entries per stream via FIFO eviction.

---

### 2. Graceful Shutdown (`SIGTERM`) Aborts In-Flight S3 Flushes and Drops Queued Flush Requests
- **Status:** Resolved
- **Files:**
  - `components/common/src/config.rs` (`DEFAULT_SHUTDOWN_FLUSH_TIMEOUT_SECS`, `ExtentNodeConfig::shutdown_flush_timeout_secs`) & `conf/extent-node.toml`
  - `components/extent-node/src/s3_flusher.rs` (`run`, `drain_remaining`, bounded shutdown grace timeout + unit tests)
  - `components/extent-node/src/stream_manager_client.rs` (`update_session` drain + stop update task before heartbeat `Disconnect`)
  - `components/extent-node/src/lib.rs` (ordered shutdown sequence in `ExtentNode::stop`)
  - `tests/s3_flush_integration.rs` (`graceful_shutdown_drains_sealed_s3_flushes_before_exit`)
- **Resolution:**
  - `ExtentNode::stop()` now executes an ordered shutdown: stops TCP accept & tick tasks → calls `reconcile_unflushed_extents()` → signals `s3_flusher` to finish in-flight uploads and drain queued `FlushRequest`s up to `shutdown_flush_timeout_secs` (default 30s) → drains pending `ExtentUpdate`s (`UpdateExtentFlushed`) in `StreamManagerClient` followed by a TCP-ordered `Heartbeat` commit barrier → sends `Disconnect` → shuts down `DownstreamPool`.
  - Unit tests verify mid-upload + queued drain completion and bounded grace-timeout exit when S3 is unavailable; integration test verifies RF=1 sealed extents are flushed to Silo and marked `Flushed` in StreamManager before `stop()` returns.

---

### 3. S3 Backpressure / Memory Budget Failure in `seal_and_create_next` Discards Sealed Extent Notifications
- **Status:** Resolved
- **Files:**
  - `components/extent-node/src/stream.rs` (`SealOutcome`, `StreamInner::is_s3_backpressured`, `seal_and_create_next`, `seal_active_only`)
  - `components/extent-node/src/store/append.rs` (`seal_and_create`, `dispatch_seal_outcome`, all 4 seal call sites)
  - `components/extent-node/src/store/tests.rs` & `components/extent-node/src/stream.rs` (unit tests)
- **Resolution:**
  - Replaced `Option<SealNotification>` with `SealOutcome::{RolledOver, SealedOnly, Skipped}`.
  - Discretionary tick seals (`IdleShrink`, `TimeBasedFlush`) pre-check S3 backpressure and `max_memory_bytes` and return `SealOutcome::Skipped` without sealing when blocked, keeping the active extent writable.
  - Mandatory `ExtentFull` seals that cannot allocate a successor (S3 backpressure or `max_memory_bytes`) return `SealOutcome::SealedOnly { sealed_extent_id, end_offset, epoch }`, immediately emitting `ForwardChecksum` + `FlushRequest` (without `UpdateExtentSealed`) and returning `ErrorCode::ExtentSealed` with the real `sealed_extent_id` instead of `ExtentId(0)`.

---

### 4. No Post-Flush Memory Eviction on Idle Streams or TTL Eviction Policy
- **Status:** Resolved
- **Files:**
  - `components/common/src/config.rs` (`DEFAULT_FLUSHED_CACHE_TTL_SECS`, `ExtentNodeConfig::flushed_cache_ttl_secs`) & `conf/extent-node.toml`
  - `components/extent-node/src/extent.rs` (`Extent::flushed_at`, `flushed_at()`, reset in `Extent::reset`)
  - `components/extent-node/src/stream.rs` (`Stream::mark_extent_flushed`, `Stream::evict_expired_flushed_extents` + unit tests)
  - `components/extent-node/src/store/{mod,forward}.rs`, `components/extent-node/src/s3_flusher.rs`, `components/extent-node/src/lib.rs`
  - `docs/design.md` (document memory TTL vs S3 bucket lifecycle policies)
- **Resolution:**
  - `Extent` now records `flushed_at: OnceLock<Instant>` on `mark_flushed()` (reset cleanly in `Extent::reset()`).
  - Primary (`s3_flusher`) and Secondaries (`handle_forward_flushed`) call `Stream::mark_extent_flushed()`, which immediately triggers `evict_oldest_extents()` and drops evicted arenas off-lock via `drop_extents_off_hot_path`.
  - Added configurable `flushed_cache_ttl_secs` (default `300s`, `0` = disabled) swept by `ExtentNodeStore::evict_expired_flushed_extents()` during the periodic tick task, releasing idle flushed extents (and idle pooled arenas) directly back to the allocator while retaining `EvictedExtentMeta`.
  - Documented in `docs/design.md` and `conf/extent-node.toml` that S3 cold object TTL/retention is managed via S3 bucket lifecycle policies.

---

## Medium Priority (Operational & Correctness Improvements)

### 5. `ClusterClient::read` Does Not Continue Across Extent Boundaries
- **Status:** Resolved
- **Files:**
  - `components/client/src/lib.rs` (`ClusterClient::read`, `read_single_extent`)
  - `tests/cluster_and_atomicity_integration.rs` (cross-extent read verification)
- **Resolution:**
  - `ClusterClient::read` now loops across consecutive extents via `seek` until `count` records have been collected, an extent returns empty, or the `Active` tail extent is reached.

---

### 6. Standardize MySQL Timestamp Precision (`NOW(3)` vs `NOW()`)
- **Status:** Resolved
- **Files:**
  - `components/stream-manager/migrations/V5__leadership_lease_millisecond_precision.sql`
  - `components/stream-manager/src/metadata.rs`
- **Resolution:**
  - Added Refinery migration `V5__leadership_lease_millisecond_precision.sql` upgrading `stream_manager_leadership.lease_until` to `DATETIME(3)`.
  - Replaced all remaining `NOW()` calls in `MetadataStore` (`seal_extent`, `seal_and_allocate`, `record_extent_sealed`, and leadership lease queries) with `NOW(3)` so every timestamp write and comparison uses consistent millisecond precision.

---

### 7. O(N) LRU Eviction Lookup Under Mutex in `S3ReadCache`
- **Status:** Resolved
- **Files:**
  - `Cargo.toml`, `components/extent-node/Cargo.toml` (`lru = "0.18"`)
  - `components/extent-node/src/s3_reader.rs`
- **Resolution:**
  - Replaced the custom `HashMap` + `VecDeque` `BoundedLru` (which performed O(N) linear scans under `parking_lot::Mutex`) with `lru::LruCache` (reusing `lru 0.18.5` already present in `Cargo.lock`) for O(1) `get`/`put` lookups and evictions.

---

### 8. Deduplicate Redundant `ForwardFlushed` Broadcast on Primary Flush Path
- **Status:** Resolved
- **Files:**
  - `components/extent-node/src/s3_flusher.rs`
  - `components/stream-manager/src/metadata.rs` (`pub async fn get_replicas_with_liveness`)
  - `components/stream-manager/src/store.rs` (`broadcast_forward_flushed`)
  - `docs/design.md`
- **Resolution:**
  - Removed the duplicate `stream.send_forward(ForwardFlushed)` from `s3_flusher.rs`; the uploader marks its own extent flushed locally and notifies StreamManager via `UpdateExtentFlushed`.
  - StreamManager is now the single authoritative broadcaster of `ForwardFlushed` (after committing `Flushed` in MySQL) and filters out dead replicas via `get_replicas_with_liveness()` to avoid futile connects during DR flushes.

---

### 9. Production Observability & Transport Security Checklist
- **Status:** Open (Architecture / Ops Decision)
- **Items:**
  - **Metrics:** Expose a Prometheus `/metrics` HTTP endpoint on `extent-node` and `stream-manager` (append QPS/latency histograms, replication quorum lag, `PendingAck` timeouts, arena memory bytes vs `max_memory_bytes`, S3 flush queue depth/errors/latency, S3 read cache hit ratio).
  - **Transport Security:** Decide whether client/internal TCP RPCs will run inside a trusted VPC/mTLS service mesh or require native TLS (`tokio-rustls`) + token/mTLS auth directly in `server` and `client`.
