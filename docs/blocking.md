# Pre-Production Blocking Issues, Design Backlog & Operational Gaps

Single consolidated tracker for open operational gaps, storage lifecycle backlog items, and remaining documentation drift in Lake Stream.

> **Architectural note (stream cardinality):** The upper protocol layer plans to adopt EMQX's **Learned Topic Structure (LTS)** algorithm to map high-cardinality MQTT topics onto a bounded number of `lake-stream` streams. As a result, `lake-stream` does not need to support tens of thousands or millions of streams (existing adaptive extent capacity, `IdleShrink`, `flushed_cache_ttl_secs`, `max_memory_bytes`, and 0..25% per-stream tick jitter are sufficient).

---

## Priority Summary (Open Items)

| Priority | Category | Issue | Rationale |
|----------|----------|-------|-----------|
| **P0** | Storage Lifecycle | [TTL / Retention Policy & MySQL Metadata GC](#1-ttl-and-retention-policy--mysql-metadata-gc) | Without durable retention GC, MySQL metadata grows forever and per-stream TTL/size limits cannot be enforced |
| **P1** | Operations | [Production Observability & Transport Security](#2-production-observability--transport-security-checklist) | Required before production rollout (Prometheus metrics + TLS/mTLS boundary decision) |
| **P2** | Storage Lifecycle | [Small-Extent S3 Compaction](#3-small-extent-compaction-under-time-based-flush) | Reduces S3 small-object count and cold-read amplification on long-lived low-traffic streams |
| **P3** | Documentation | [Remaining Documentation Drift](#4-remaining-documentation-drift) | Minor doc/spec discrepancies in `docs/design.md` and `docs/frame-format.md` |

---

## Open Issues

### 1. TTL and Retention Policy & MySQL Metadata GC
- **Status:** Open (P0)
- **Problem:** In-memory flushed extent eviction supports a TTL (`flushed_cache_ttl_secs`, default 300s), and [`design.md`](design.md) currently delegates cold S3 object expiry to S3 bucket lifecycle policies. However, there is no per-stream retention policy (time-based or size-based) and no garbage collection for expired MySQL `extent` / `stream_replica` rows. Without retention GC, metadata grows unboundedly and per-stream retention cannot be enforced.
- **Proposed Solution:**
  - Add per-stream retention columns:
    ```sql
    ALTER TABLE stream ADD COLUMN retention_seconds BIGINT DEFAULT -1;  -- -1 = infinite
    ALTER TABLE stream ADD COLUMN retention_bytes   BIGINT DEFAULT -1;
    ```
  - Run a leader-only **GC background task** (like the heartbeat checker) that periodically scans sealed/flushed extents and deletes those past retention:
    - **Time-based:** delete extents where `sealed_at + retention_seconds < NOW(3)`.
    - **Size-based:** for a stream exceeding `retention_bytes`, delete oldest extents until within budget.
  - Deletion sequence: remove S3 object (if flushed) → remove MySQL metadata (`extent`, `stream_replica`).
- **Open Questions:**
  - How does retention interact with compaction (#3)? Compacted extents should inherit the latest `sealed_at` of their constituents.

---

### 2. Production Observability & Transport Security Checklist
- **Status:** Open (P1 — Architecture / Ops Decision)
- **Items:**
  - **Metrics:** Expose a Prometheus `/metrics` HTTP endpoint on `extent-node` and `stream-manager` (append QPS/latency histograms, replication quorum lag, `PendingAck` timeouts, arena memory bytes vs `max_memory_bytes`, S3 flush queue depth/errors/latency, S3 read cache hit ratio).
  - **Transport Security:** Decide whether client/internal TCP RPCs will run inside a trusted VPC/mTLS service mesh or require native TLS (`tokio-rustls`) + token/mTLS auth directly in `server` and `client`.

---

### 3. Small-Extent Compaction Under Time-Based Flush
- **Status:** Open (P2 — Storage Lifecycle)
- **Problem:** Time-based sealing (`flush_interval_secs`, default 60s via `SealReason::TimeBasedFlush`) bounds RPO, but for a low-traffic stream with long retention it produces up to 1,440 tiny S3 objects/day (~43K objects/month per stream). Even with bounded stream counts under LTS, accumulating thousands of tiny S3 objects increases S3 request overhead and cold-read amplification when scanning historical ranges.
- **Proposed Solution:**
  - Leader-only background compaction task merges consecutive small flushed extents into larger S3 objects (target 64–256 MB).
  - Atomically updates MySQL metadata (insert merged extent, delete old extents and replicas), then deletes old S3 objects.
- **Open Questions:**
  - Should compaction run asynchronously (allowing reads from old extents during merge)?
  - Trigger policy: consecutive small-extent count per stream vs scheduled interval?
  - How does `extent_id` replacement interact with consumer offset bookmarks (logical offsets remain stable)?

---

### 4. Remaining Documentation Drift
- **Status:** Open (P3 — Documentation)
- **Items:**
  1. **`ForwardFlushed` broadcast attribution:** Commit `747e568` consolidated `ForwardFlushed` broadcasting in Stream Manager (`components/stream-manager/src/store.rs:1700-1755`); `s3_flusher.rs` only notifies SM via `UpdateExtentFlushed`. While `docs/design.md:565, 573` reflect this, `docs/design.md:175, 283, 658` and `docs/frame-format.md:198` still state that the Primary / S3 Flusher broadcasts `ForwardFlushed` to secondaries.
  2. **Recent FlatBuffers fields/variants omitted in `docs/frame-format.md`:**
     - `Read` includes `s3_key: string` (`components/rpc/flatbuffers/protocol.fbs:65`) for stateless S3 cold reads, omitted from `docs/frame-format.md:369-376`.
     - `SealExtentNodeCommit` carries `request_id: uint32` and returns `SealExtentNodeCommitResp` (`FLAG_SEAL_COMMIT_RESP = 0x03`, `protocol.fbs:189-202`, `components/extent-node/src/store/seal.rs:481-553`), whereas `docs/frame-format.md:308-319` still describes Commit as fire-and-forget with no `request_id` or response.
  3. **Minor inaccuracies in `docs/design.md`:**
     - `docs/design.md:454` writes `index[seq].store(byte_pos as u32, Release)` instead of `(byte_pos + 1) as u32` (contradicting line 449 and `components/extent-node/src/extent.rs:21`).
     - `docs/design.md:598-599` shows `NOW()` in leadership lease SQL, whereas `components/stream-manager/src/metadata.rs:1628-1629` and migration `V5` use millisecond-precision `NOW(3)`.
     - `docs/design.md:290-305` (Key Rust Dependencies) omits `lru` (used by `S3ReadCache` in `s3_reader.rs`) and `papaya` (used by `ExtentNodeStore`).

---

## Resolved Pre-Production Issues

### R1. Stateless S3 Cold Reads Fail After ExtentNode Restart or Replica Replacement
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

### R2. Graceful Shutdown (`SIGTERM`) Aborts In-Flight S3 Flushes and Drops Queued Flush Requests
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

### R3. S3 Backpressure / Memory Budget Failure in `seal_and_create_next` Discards Sealed Extent Notifications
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

### R4. No Post-Flush Memory Eviction on Idle Streams or TTL Eviction Policy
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

### R5. `ClusterClient::read` Does Not Continue Across Extent Boundaries
- **Status:** Resolved
- **Files:**
  - `components/client/src/lib.rs` (`ClusterClient::read`, `read_single_extent`)
  - `tests/cluster_and_atomicity_integration.rs` (cross-extent read verification)
- **Resolution:**
  - `ClusterClient::read` now loops across consecutive extents via `seek` until `count` records have been collected, an extent returns empty, or the `Active` tail extent is reached.

---

### R6. Standardize MySQL Timestamp Precision (`NOW(3)` vs `NOW()`)
- **Status:** Resolved
- **Files:**
  - `components/stream-manager/migrations/V5__leadership_lease_millisecond_precision.sql`
  - `components/stream-manager/src/metadata.rs`
- **Resolution:**
  - Added Refinery migration `V5__leadership_lease_millisecond_precision.sql` upgrading `stream_manager_leadership.lease_until` to `DATETIME(3)`.
  - Replaced all remaining `NOW()` calls in `MetadataStore` (`seal_extent`, `seal_and_allocate`, `record_extent_sealed`, and leadership lease queries) with `NOW(3)` so every timestamp write and comparison uses consistent millisecond precision.

---

### R7. O(N) LRU Eviction Lookup Under Mutex in `S3ReadCache`
- **Status:** Resolved
- **Files:**
  - `Cargo.toml`, `components/extent-node/Cargo.toml` (`lru = "0.18"`)
  - `components/extent-node/src/s3_reader.rs`
- **Resolution:**
  - Replaced the custom `HashMap` + `VecDeque` `BoundedLru` (which performed O(N) linear scans under `parking_lot::Mutex`) with `lru::LruCache` (reusing `lru 0.18.5` already present in `Cargo.lock`) for O(1) `get`/`put` lookups and evictions.

---

### R8. Deduplicate Redundant `ForwardFlushed` Broadcast on Primary Flush Path
- **Status:** Resolved
- **Files:**
  - `components/extent-node/src/s3_flusher.rs`
  - `components/stream-manager/src/metadata.rs` (`pub async fn get_replicas_with_liveness`)
  - `components/stream-manager/src/store.rs` (`broadcast_forward_flushed`)
  - `docs/design.md`
- **Resolution:**
  - Removed the duplicate `stream.send_forward(ForwardFlushed)` from `s3_flusher.rs`; the uploader marks its own extent flushed locally and notifies StreamManager via `UpdateExtentFlushed`.
  - StreamManager is now the single authoritative broadcaster of `ForwardFlushed` (after committing `Flushed` in MySQL) and filters out dead replicas via `get_replicas_with_liveness()` to avoid futile connects during DR flushes.
