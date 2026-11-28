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
- **Status:** Open
- **Files:**
  - `components/extent-node/src/lib.rs` (`ExtentNode::start` lines 118–128, `ExtentNode::stop` lines 221–234)
  - `components/extent-node/src/s3_flusher.rs` (`run`, lines 40–52)
- **Problem:**
  - `ExtentNode::stop()` broadcasts `shutdown_tx`, immediately cancelling `s3_flusher::run` via `tokio::select!`.
  - Any in-progress S3 upload or queued `FlushRequest` in `flush_rx` is aborted mid-flight, and non-empty active extents are not drained/flushed.
  - During a rolling deploy on RF=2, rolling two nodes faster than StreamManager's `flush_staleness_threshold_ms` (default 5 min) risks losing sealed-but-unflushed extents.
- **Proposed Fix:**
  - On shutdown:
    1. Stop the TCP accept loop and notify StreamManager (`Disconnect`) so new writes move away.
    2. Seal/enqueue any remaining unflushed sealed extents (and optionally non-empty active primary extents) into `flush_tx`.
    3. Close `flush_tx` and let `s3_flusher::run` drain queued uploads to completion within a configurable bounded grace timeout (e.g. `shutdown_flush_timeout_secs`) instead of cancelling it immediately via `tokio::select!`.
- **Acceptance Criteria:**
  - An integration test queues/starts an S3 flush, triggers `ExtentNode::stop()`, and verifies the S3 object finishes uploading and SM marks the extent `Flushed` before `stop()` returns.

---

### 3. S3 Backpressure / Memory Budget Failure in `seal_and_create_next` Discards Sealed Extent Notifications
- **Status:** Open
- **Files:**
  - `components/extent-node/src/stream.rs` (`seal_and_create_next`, lines 966–1021)
  - `components/extent-node/src/store/append.rs` (system tick path lines 171–186, extent-full path lines 190–226)
- **Problem:**
  - `seal_and_create_next()` seals `active_id` first (line 971), then calls `try_create_next_extent()`, and returns `None` when S3 backpressure or `max_memory_bytes` blocks allocation (line 1005).
  - Returning `None` loses `(active_id, end_offset)`, so `append.rs` skips `send_extent_update`, `send_forward_checksum`, and immediate `send_flush_request` (delaying flush until the periodic `reconcile_unflushed_extents()` tick) and sends `ErrorCode::ExtentSealed` with `ExtentId(0)`.
  - If triggered by a periodic system tick (`TimeBasedFlush` or `IdleShrink`), the stream is left sealed with no active extent, causing the next client append to fail and force an unnecessary epoch bump.
- **Proposed Fix:**
  - Return a richer outcome enum (e.g. `SealOutcome::RolledOver(SealNotification)` vs. `SealOutcome::SealedOnly { sealed_extent_id, end_offset, epoch }`), or pre-check backpressure/memory budget before sealing on tick-driven `IdleShrink` seals.
  - On `SealedOnly`, still emit `ForwardChecksum` and `FlushRequest` for `sealed_extent_id`, and return the real `sealed_extent_id` in `ErrorCode::ExtentSealed`.
- **Acceptance Criteria:**
  - Unit tests cover S3 backpressure and `max_memory_bytes` exhaustion on both `ExtentFull` and `TimeBasedFlush`/`IdleShrink` ticks, verifying `ForwardChecksum` + `FlushRequest` are sent and `ExtentSealed` carries the real `ExtentId`.

---

### 4. No Post-Flush Memory Eviction on Idle Streams or TTL Eviction Policy
- **Status:** Open
- **Files:**
  - `components/extent-node/src/stream.rs` (`evict_oldest_extents`, lines 216–265)
  - `components/extent-node/src/store/forward.rs` (`handle_forward_flushed`, lines 554–601)
  - `components/extent-node/src/s3_flusher.rs` (post-flush bookkeeping, lines 185–196)
- **Problem:**
  - `evict_oldest_extents()` only runs when a **new** extent is created (`try_create_next_extent` / `register_extent`).
  - Marking an extent `Flushed` (on Primary after upload, or on Secondaries via `ForwardFlushed`) never triggers eviction.
  - Idle streams therefore retain up to `cache_extents` (default `4 × up to 256 MiB = 1 GiB` per stream) in memory indefinitely on both Primary and Secondaries.
  - There is also no memory TTL eviction (and S3 cold retention relies on external bucket lifecycle rules, which should be documented explicitly).
- **Proposed Fix:**
  - Trigger `evict_oldest_extents` when an extent is marked `Flushed` (in `s3_flusher` and `handle_forward_flushed`), dropping evicted arenas off-lock via `drop_extents_off_hot_path`.
  - Add an optional memory TTL (e.g. `flushed_cache_ttl_secs`) swept during the periodic system tick so flushed extents on idle streams are evicted even when total extents `<= cache_extents`.
  - Document that S3 object TTL/retention is managed via S3 bucket lifecycle policies.
- **Acceptance Criteria:**
  - Unit tests verify flushed extents are evicted promptly upon `ForwardFlushed` / flush completion and after `flushed_cache_ttl_secs` on idle streams, freeing arena memory (`allocated_arena_bytes()` drops).

---

## Medium Priority (Operational & Correctness Improvements)

### 5. `ClusterClient::read` Does Not Continue Across Extent Boundaries
- **Status:** Open
- **Files:** `components/client/src/lib.rs` (`ClusterClient::read`, lines 1099–1223)
- **Problem:**
  - `ClusterClient::read(stream_id, offset, count)` calls `seek(stream_id, offset)` once and reads only from that extent. Requests whose `count` spans an extent boundary silently return fewer than `count` messages.
- **Proposed Fix:**
  - Either loop across consecutive extents until `count` records are collected (or active tail is reached), or explicitly document single-extent semantics on `ClusterClient::read` and provide a multi-extent reader helper.

---

### 6. Standardize MySQL Timestamp Precision (`NOW(3)` vs `NOW()`)
- **Status:** Open
- **Files:**
  - `components/stream-manager/src/metadata.rs` (lines 633, 945, 1597, 1620, 1655, 1761)
  - `components/stream-manager/migrations/V4__create_node_metrics_and_leadership.sql` (line 14: `lease_until DATETIME`)
- **Problem:**
  - `sealed_at` is `DATETIME(3)` and `get_stale_sealed_extents` compares against `NOW(3)`, while `seal_extent`, legacy `seal_and_allocate`, and `record_extent_sealed` still write `NOW()` (second precision). `stream_manager_leadership.lease_until` is also whole-second `DATETIME`.
- **Proposed Fix:**
  - Update remaining `NOW()` calls in `metadata.rs` to `NOW(3)` and add a migration upgrading `lease_until` to `DATETIME(3)` so all timestamp comparisons share consistent millisecond precision.

---

### 7. O(N) LRU Eviction Lookup Under Mutex in `S3ReadCache`
- **Status:** Open
- **Files:** `components/extent-node/src/s3_reader.rs` (`BoundedLru`, lines 65–109)
- **Problem:**
  - `BoundedLru::get` and `insert` scan `VecDeque` linearly (`iter().position(...)`) under a `parking_lot::Mutex` across up to 4,096 chunk entries.
- **Proposed Fix:**
  - Replace custom `BoundedLru` with the `lru` crate (already in `Cargo.lock`) for O(1) `get`/`put` operations.

---

### 8. Deduplicate Redundant `ForwardFlushed` Broadcast on Primary Flush Path
- **Status:** Open
- **Files:**
  - `components/extent-node/src/s3_flusher.rs` (line 195)
  - `components/stream-manager/src/store.rs` (`handle_update_extent_flushed`, line 1700)
- **Problem:**
  - On normal Primary flushes, both the Primary (`s3_flusher`) and StreamManager (`handle_update_extent_flushed`) broadcast `ForwardFlushed` to secondaries. Idempotent and harmless, but doubles control frames and logs per flush.
- **Proposed Fix:**
  - Keep SM's broadcast (required for DR secondary flushes and authoritative metadata confirmation) or skip broadcasting back to the uploader/already-notified replicas.

---

### 9. Production Observability & Transport Security Checklist
- **Status:** Open (Architecture / Ops Decision)
- **Items:**
  - **Metrics:** Expose a Prometheus `/metrics` HTTP endpoint on `extent-node` and `stream-manager` (append QPS/latency histograms, replication quorum lag, `PendingAck` timeouts, arena memory bytes vs `max_memory_bytes`, S3 flush queue depth/errors/latency, S3 read cache hit ratio).
  - **Transport Security:** Decide whether client/internal TCP RPCs will run inside a trusted VPC/mTLS service mesh or require native TLS (`tokio-rustls`) + token/mTLS auth directly in `server` and `client`.
