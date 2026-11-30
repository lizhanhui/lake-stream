# Pre-Production Blocking Issues, Design Backlog & Operational Gaps

Single consolidated tracker for open operational gaps, storage lifecycle backlog items, and remaining documentation drift in Lake Stream.

> **Architectural note (stream cardinality):** The upper protocol layer plans to adopt EMQX's **Learned Topic Structure (LTS)** algorithm to map high-cardinality MQTT topics onto a bounded number of `lake-stream` streams. As a result, `lake-stream` does not need to support tens of thousands or millions of streams (existing adaptive extent capacity, `IdleShrink`, `flushed_cache_ttl_secs`, `max_memory_bytes`, and 0..25% per-stream tick jitter are sufficient).

---

## Priority Summary (Open Items)

| Priority | Category | Issue | Rationale |
|----------|----------|-------|-----------|
| **P0** | Storage Lifecycle | [TTL / Retention Policy & MySQL Metadata GC](#1-ttl-and-retention-policy--mysql-metadata-gc) | Without durable retention GC, MySQL metadata grows forever and per-stream TTL/size limits cannot be enforced |
| **P0** | Data Integrity | [Recycled Extent Pool Stale Index Truncates S3 Flushes](#4-recycled-extent-pool-arenas-retain-stale-index-entries-causing-s3-truncation-or-panic) | `Extent::reset()` leaves stale `ExtentIndex` slots read by `ExtentFlushSnapshot::from_extent`, silently truncating S3 `.dat` objects or panicking `s3_flusher` |
| **P0** | Data Durability | [Rejected Truncated Flush Still Broadcasts `ForwardFlushed`](#5-rejected-truncated-or-wrong-epoch-flush-still-broadcasts-forwardflushed) | `record_extent_flushed` returns `Ok(())` when rejecting truncated/wrong-epoch flushes, causing SM to broadcast `ForwardFlushed` and evict unflushed data from RAM |
| **P0** | Consistency / Failover | [Fallback Seal After Unreplicated Rollover Overlaps Extent Ranges](#6-fallback-quorum-seal-after-unreplicated-rollover-creates-overlapping-mysql-extent-ranges) | `bump_epoch_and_seal_allocate` fails to update/prune superseded `Sealed` autonomous extents or clamp against `Flushed` S3 offsets, creating overlapping extent offsets |
| **P0** | Memory Safety | [Zero-Capacity Allocator UB & Unvalidated Extent Bounds](#7-zero-capacity-allocator-undefined-behavior-and-unvalidated-extent-capacity-bounds) | `ForwardInitExtent` with `extent_capacity = 0` calls `std::alloc::alloc` on a zero-sized `Layout` (UB); `CreateStream` lacks `[4B, 256 MiB]` bounds and casts `u32 as i32` |
| **P0** | Cold Read Safety | [`S3ReadCache` Key Collision & Unvalidated `Read.s3_key`](#8-s3readcache-key-collision-and-unvalidated-client-s3-key-on-cold-reads) | Cold reads accept unvalidated client `s3_key`, skip `header.stream_id` verification, and key `S3ReadCache` only by `(StreamId, ExtentId)`, allowing cache poisoning |
| **P1** | Operations | [Production Observability & Transport Security](#2-production-observability--transport-security-checklist) | Required before production rollout (Prometheus metrics + TLS/mTLS boundary decision) |
| **P1** | Wire / Replication | [Frame & Channel Size Mismatches (`>32 MiB` / `>64 MiB`)](#9-wire-and-channel-frame-size-mismatches-on-large-reads-and-coalesced-batches) | Uncapped `ReadResp > 64 MiB` drops client TCP connections; `Append` or coalesced `ForwardBatch > 32 MiB` exceeds `DownstreamSender` cap and quarantines all secondaries |
| **P1** | Client / RPC | [Silent `response_tx` Drops & `ClusterClient` Eviction Cascades](#10-silent-deferred-response-drops-and-clusterclient-connection-eviction-cascades) | `mpsc::channel(1024)` drops ACKs on burst pipelining, causing 2s client timeouts that evict the shared EN socket and trigger false `sm.seal()` storms |
| **P1** | MySQL Scalability | [3s `extent` Full-Table Scans, 10-Conn Pool & Progress Contention](#11-mysql-full-table-scans-missing-indexes-small-pool-and-progress-lock-contention) | Missing leading-`state` and `(stream_id, end_offset)` indexes cause 3 full scans every 3s; `max_connections(10)` saturates under 5s `FOR UPDATE` progress reports |
| **P1** | Control Plane | [SM Ephemeral Socket Churn, `ForwardFlushed` Race & Blocking Boot](#12-stream-manager-ephemeral-socket-churn-forwardflushed-abort-race-and-blocking-startup-reconciliation) | SM lacks an EN connection pool, aborts `ForwardFlushed` writers after a 10ms sleep, and blocks `Server::run()` behind sequential startup reconciliation |
| **P1** | DR Flush | [Empty (`0`-Record) Sealed Extents Loop Forever in `flush_stale_extents`](#13-empty-zero-record-sealed-extents-loop-indefinitely-in-stale-flush-scanner) | Lazy secondaries never hold 0-record extents when a Primary dies before first append, causing SM to retry `FlushExtent` every 3s indefinitely |
| **P1** | Security | [Unauthenticated Plaintext RPC & Default-Disabled `NetworkPolicy`](#14-unauthenticated-plaintext-rpc-and-default-disabled-helm-networkpolicy) | Unauthenticated `:9800`/`:9801` allows `Connect`/`Disconnect` spoofing and unauthorized data access; Helm `networkPolicy.enabled` defaults to `false` |
| **P2** | Storage Lifecycle | [Small-Extent S3 Compaction](#3-small-extent-compaction-under-time-based-flush) | Reduces S3 small-object count and cold-read amplification on long-lived low-traffic streams |
| **P2** | Replication | [Quarantined Secondary Under `RF >= 3` Never Self-Heals](#15-quarantined-secondary-under-rf-3-never-self-heals-without-unrelated-failover) | Stream stays silently degraded at `RF - 1` indefinitely while the quarantined Secondary still heartbeats `Alive` to SM |
| **P2** | Failover Latency | [Triple Primary Seal Timeout (~4.1s) & Sequential Lease Overrun](#16-redundant-triple-primary-seal-timeout-stalls-failover-and-risks-lease-expiry) | `seal_and_advance_epoch` retries unreachable Primary 3 times (up to ~4.1s per stream) sequentially on the 10s leadership-renewal loop |
| **P2** | Observability / Config | [Missing SM Metrics, Dead Timeout Configs & `flushed` Gauge Bug](#17-missing-streammanager-metrics-dead-timeout-configs-and-unreachable-flushed-extent-gauge) | SM exports zero metrics; `StreamManagerConfig` timeout fields are unused; `en_extents_total{state="flushed"}` is unreachable and always `0` |
| **P2** | Kubernetes / CI | [Helm Multi-AZ Blindness, Concurrent Migrations & Unlocked Builds](#18-kubernetes-multi-az-topology-blindness-concurrent-schema-migrations-and-unlocked-builds) | Static `AVAILABILITY_ZONE=""` disables cross-AZ spreading; 2 SM pods race on Refinery DDL without `GET_LOCK`; Dockerfile/CI omit `--locked` and `clippy`/`fmt` |
| **P2** | Hot Path / Docs | [Batch Resume Gap, Split-Batch Hang, `IdentityHasher` & Doc Drift](#19-hot-path-batch-edge-cases-identityhasher-collisions-and-design-doc-drift) | `handle_append_batch_inner` skips deferred-successor resume; `append_split_raw_batch` early-returns without error reply; `h2=0` SwissTable collisions; minor `design.md` drift |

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

### 4. Recycled Extent Pool Arenas Retain Stale Index Entries Causing S3 Truncation or Panic
- **Status:** Open (P0 — Data Integrity / Silent Data Loss)
- **Files:**
  - `components/extent-node/src/extent.rs` (`Extent::reset`, `Extent::index_lookup`)
  - `components/extent-node/src/s3_codec.rs` (`ExtentFlushSnapshot::from_extent`)
  - `components/extent-node/src/s3_flusher.rs` (`flush`)
- **Problem:** `Extent::reset()` reuses the demand-paged `mmap` `ExtentIndex` without clearing entries, relying on `committed_offset` to bound reads. However, `Extent::index_lookup(seq)` does not check `seq < self.message_count()`, and on every normal S3 flush (`record_count == local_count`), `ExtentFlushSnapshot::from_extent` calls `extent.index_lookup(record_count as u64)` — one slot *past* the last written record (`0..record_count - 1`). Once `extent_pool` activates (automatically via `StreamInner::extent_pool_active()` at `max_extent_capacity`, or when `enable_extent_pool = true`) and a recycled extent flushes fewer records than a prior generation (e.g. larger payloads or a 60s `TimeBasedFlush`), `index[record_count]` returns a stale `byte_pos` from the prior generation:
  - If `stale_byte_pos <= full_data.len()`, `full_data.slice(0..byte_end)` silently truncates the S3 object mid-record, computes a valid S3 CRC32 over the truncated bytes, uploads it to the canonical key, marks the extent `Flushed` in MySQL, and evicts the in-memory data across all replicas.
  - If `stale_byte_pos > full_data.len()`, `full_data.slice(0..byte_end)` panics inside `s3_flusher`, leaking `Stream::flush_in_progress` (since `finish_flush` lacks a `Drop` guard) and permanently blocking eviction on that stream.
- **Proposed Solution:**
  - Bound `Extent::index_lookup(seq)` with `if seq >= self.message_count() { return None; }`.
  - In `ExtentFlushSnapshot::from_extent`, only query `extent.index_lookup(local_end_seq)` when `record_count < local_count`; otherwise use `full_data.len()` directly.
  - Wrap `Stream::finish_flush(extent_id)` in an RAII `Drop` guard inside `s3_flusher::flush`.

---

### 5. Rejected Truncated or Wrong-Epoch Flush Still Broadcasts ForwardFlushed
- **Status:** Open (P0 — Data Durability)
- **Files:**
  - `components/stream-manager/src/metadata.rs` (`MetadataStore::record_extent_flushed`)
  - `components/stream-manager/src/store.rs` (`StreamManagerStore::handle_extent_update`)
- **Problem:** `MetadataStore::record_extent_flushed` rejects truncated flushes (`db_end_offset > 0 && end_offset < db_end_offset`) and mismatched extent epochs (`epoch != extent_epoch`) by keeping the MySQL row in `ExtentState::Sealed`, yet both rejection branches return `Ok(())`. `StreamManagerStore::handle_extent_update` treats any `Ok(())` as a finalized flush and unconditionally calls `broadcast_forward_flushed(*stream_id, *epoch, *extent_id)`. All alive replicas (including the replica holding the complete `[start_offset, db_end_offset)` data) mark the extent `FLAG_FLUSHED` and evict it from memory before the canonical S3 object exists.
- **Proposed Solution:**
  - Change `record_extent_flushed` to return `Result<bool, StorageError>` (`Ok(true)` iff the DB row is in `ExtentState::Flushed` at the authoritative `end_offset`).
  - Gate `broadcast_forward_flushed` in `handle_extent_update` strictly on `Ok(true)`.

---

### 6. Fallback Quorum Seal After Unreplicated Rollover Creates Overlapping MySQL Extent Ranges
- **Status:** Open (P0 — Consistency / Failover)
- **Files:**
  - `components/stream-manager/src/metadata.rs` (`MetadataStore::bump_epoch_and_seal_allocate`)
  - `components/stream-manager/src/store.rs` (`seal_and_advance_epoch`, `resolve_committed_offset`)
- **Problem:** Autonomous Primary `ExtentFull` rollover seals locally without waiting for secondary `AckQueue` quorum and immediately sends `UpdateExtentSealed(sealed_extent_id=k, end_offset=1000, new_extent_id=k+1)` to SM, persisting Extent `k` as `Sealed [0, 1000)` and Extent `k+1` as `Active [1000, 1000)`. If the Primary dies while surviving Secondaries only hold `[0, 950)` on Extent `k`, fallback quorum seal resolves `(sealed_eid=k, start=0, end=950)`. `bump_epoch_and_seal_allocate` then:
  1. Executes `UPDATE extent SET state = Sealed, end_offset = 950 WHERE stream_id = ? AND extent_id = k AND state = Active`, matching 0 rows because Extent `k` is already `Sealed` (leaving Extent `k` at `[0, 1000)`).
  2. Seals Extent `k+1` at `[1000, 1000)` and inserts Extent `k+2` (`epoch + 1`) at `start_offset = 950`.
  - Subsequent `seek_extent` queries (`ORDER BY extent_id ASC LIMIT 1`) route reads for offsets `950..1000` to Extent `k` (returning empty on surviving replicas) instead of Extent `k+2` where `950..1000` were newly ACKed. Conversely, if Extent `k` was already `Flushed` to S3 at `1000` while a Secondary had quarantined at `950`, `new_start_offset` rewinds below durable S3 data.
- **Proposed Solution:**
  - Inside `bump_epoch_and_seal_allocate` (under `SELECT ... FOR UPDATE`), query `MAX(end_offset)` across `Flushed` extents in `expected_epoch` and clamp `effective_end_offset >= max_flushed_end_offset`.
  - Delete any non-`Flushed` extents in `expected_epoch` with `start_offset >= effective_end_offset` (or `extent_id > effective_sealed_extent_id`), and update `end_offset = effective_end_offset` on `effective_sealed_extent_id` when `state IN (Active, Sealed)`.

---

### 7. Zero-Capacity Allocator Undefined Behavior and Unvalidated Extent Capacity Bounds
- **Status:** Open (P0 — Memory Safety / Input Validation)
- **Files:**
  - `components/extent-node/src/extent.rs` (`Extent::with_capacity_and_budget`)
  - `components/extent-node/src/store/forward.rs` (`handle_forward_init_extent`)
  - `components/stream-manager/src/store.rs` (`handle_create_stream`)
  - `components/stream-manager/src/metadata.rs` (`create_stream_with_initial_extent`)
- **Problem:**
  - `Extent::with_capacity_and_budget` constructs `Layout::from_size_align(capacity as usize, 8)` (which succeeds when `capacity == 0`) and passes it to `unsafe { std::alloc::alloc(layout) }` (and `dealloc` on `Drop`), triggering immediate Undefined Behavior when `capacity == 0`. `handle_forward_init_extent` normalizes `min_extent_capacity` and `max_extent_capacity` when `0`, but never validates `extent_capacity == 0`.
  - `handle_create_stream` neither enforces `min_capacity >= MIN_RECORD_SIZE` (`1..=3` bytes permanently bricks the stream since every record requires a 4-byte length prefix) nor caps `max_capacity` (`>= 2 GiB` wraps negative when cast `as i32` into MySQL `INT`).
- **Proposed Solution:**
  - Assert `capacity >= MIN_RECORD_SIZE` inside `Extent::with_capacity_and_budget` and reject `extent_capacity < MIN_RECORD_SIZE` in `handle_forward_init_extent`.
  - Enforce `MIN_RECORD_SIZE <= min_capacity <= max_capacity <= DEFAULT_MAX_EXTENT_CAPACITY` in `handle_create_stream` and `handle_register_extent`, and store capacities as unsigned or validated positive integers.

---

### 8. S3ReadCache Key Collision and Unvalidated Client S3 Key on Cold Reads
- **Status:** Open (P0 — Cold Read Integrity / Security)
- **Files:**
  - `components/extent-node/src/s3_reader.rs` (`HeaderCacheKey`, `ChunkCacheKey`, `S3ReadCache::read_extent_by_key`)
  - `components/extent-node/src/store/read.rs` (`ExtentNodeStore::handle_read`)
- **Problem:** Stateless S3 cold reads accept an arbitrary `s3_key` string in `VariableHeader::Read`. `handle_read` does not verify that `s3_key` starts with `{s3_namespace}/data/{stream_id}/`, `read_extent_by_key` does not verify `header.stream_id == stream_id.0 as u64` after decoding `S3ExtentHeader`, and `S3ReadCache` keys both `headers` and `chunks` solely by `(StreamId, ExtentId)` (ignoring `s3_key`). A buggy or untrusted client (or future extent compaction changing `s3_key`) can read arbitrary bucket objects and poison `S3ReadCache` so subsequent legitimate reads for `(stream_id, extent_id)` return another stream's records.
- **Proposed Solution:**
  - Validate `s3_key` against `{s3_namespace}/data/{stream_id}/` in `handle_read` and check `header.stream_id == stream_id.0 as u64` in `read_extent_by_key`.
  - Include `s3_key` (e.g. `Arc<str>` or `(StreamId, ExtentId, start_offset, end_offset)`) in `HeaderCacheKey` and `ChunkCacheKey`.

---

### 9. Wire and Channel Frame Size Mismatches on Large Reads and Coalesced Batches
- **Status:** Open (P1 — Wire Protocol / Replication)
- **Files:**
  - `components/extent-node/src/store/read.rs` (`ExtentNodeStore::handle_read`)
  - `components/extent-node/src/downstream.rs` (`DEFAULT_DOWNSTREAM_CHANNEL_MAX_BYTES`, `DownstreamSender::try_send`)
  - `components/server/src/handler.rs` (`serve_connection_with_deferred`)
  - `components/rpc/src/frame/mod.rs` (`MAX_FRAME_BODY_LEN`)
- **Problem:**
  - `handle_read` concatenates all `count` requested records into `ReadResp` without a byte ceiling. When `count * record_size` exceeds `MAX_FRAME_BODY_LEN` (64 MiB — e.g. reading `count = 100` of 1 MiB records), `Frame::encode_header` fails inside `write_frames_vectored` and drops the client TCP connection, making those batches unreadable across all replicas.
  - `MAX_FRAME_BODY_LEN` permits 64 MiB frames and `serve_connection_with_deferred` greedily batches consecutive `Append` frames without a byte ceiling into a single `ForwardBatch`, yet `DownstreamSender` sets `DEFAULT_DOWNSTREAM_CHANNEL_MAX_BYTES = 32 MiB`. Any single `Append > 32 MiB` or server-coalesced `ForwardBatch > 32 MiB` is unconditionally rejected by `DownstreamSender::try_send` even when `queued_bytes == 0`, dropping replication and quarantining all secondaries.
- **Proposed Solution:**
  - Cap `ReadResp` payload size in `handle_read` (e.g. 32 MiB, always returning at least 1 record if `<= MAX_FRAME_BODY_LEN`); `ClusterClient::read` already loops over partial `ReadResp.count`.
  - Add a byte cap (e.g. 4–8 MiB) to server-side greedy `Append` and `Forward` batching in `serve_connection_with_deferred`, and raise `DEFAULT_DOWNSTREAM_CHANNEL_MAX_BYTES` (or allow a single frame when `prev == 0`) so valid frames up to the max record size can replicate.

---

### 10. Silent Deferred Response Drops and ClusterClient Connection Eviction Cascades
- **Status:** Open (P1 — Client / Server Reliability)
- **Files:**
  - `components/server/src/handler.rs` (`serve_connection_with_deferred`)
  - `components/extent-node/src/ack_queue.rs` (`AckQueue::enqueue`, `AckQueueInner::drain_quorum`, `fail_all_pending`)
  - `components/extent-node/src/store/append.rs`
  - `components/client/src/lib.rs` (`ClusterClient::en_pool`, `read_from_en_with_reconnect`, `append`, `append_batch`)
- **Problem:**
  - `serve_connection_with_deferred` allocates `mpsc::channel::<Frame>(1024)`, and `AckQueue` / `append` send deferred `AppendAck`s via `let _ = response_tx.try_send(frame)`. If >1,024 responses queue up on a multiplexed connection (e.g. `ClusterClient` routes all streams on an ExtentNode over a single `StreamClient`), `try_send` silently drops ACKs on `TrySendError::Full`.
  - Affected callers stall until `request_timeout` (2s, `StorageError::Network`), whereupon `ClusterClient::append` evicts the shared `StreamClient` (aborting in-flight requests for every other stream on that EN) and calls `sm.seal(stream_id, route.epoch)`, triggering cascading epoch-bump storms against healthy Primaries.
  - `ClusterClient::read_from_en_with_reconnect` also calls `evict_extent_node_client(addr)` on *any* error (including `UnknownStream` or `InternalError`), churning the shared TCP connection on non-network errors.
- **Proposed Solution:**
  - Increase or byte-bound the per-connection response queue and log/close the connection if a live client overflows it rather than silently dropping individual `request_id` responses.
  - Pool multiple sharded connections per ExtentNode in `ClusterClient`, evict connections only on `StorageError::Network`, and refresh routes (`describe_stream`) before issuing `sm.seal()` on ambiguous timeouts.

---

### 11. MySQL Full-Table Scans Missing Indexes Small Pool and Progress Lock Contention
- **Status:** Open (P1 — Metadata Scalability)
- **Files:**
  - `components/stream-manager/migrations/V1__initial_schema.sql`
  - `components/stream-manager/src/metadata.rs` (`MetadataStore::connect`, `get_streams_with_active_extents`, `get_unready_active_extents`, `get_stale_sealed_extents`, `seek_extent`, `describe_stream_extents`, `record_extent_progress`)
  - `components/extent-node/src/stream_manager_client.rs` (`update_session`)
- **Problem:**
  - `extent` only has `PRIMARY KEY (stream_id, extent_id)` and `INDEX idx_stream_state (stream_id, state)`. Every 3s, `heartbeat_checker` executes `get_streams_with_active_extents` (`WHERE e.state = 1`), `get_unready_active_extents` (`WHERE state = 1 AND primary_ready = 0`), and `get_stale_sealed_extents` (`WHERE e.state = 2 AND sealed_at < ...`) — none have `state` as the leading index column, causing 3 full scans of `extent` every 3 seconds as historical `Flushed` rows grow into the millions.
  - `seek_extent` lacks an index on `(stream_id, end_offset)` (scanning all historical extents of a stream linearly), `node` lacks an index on `addr`, and `describe_stream_extents(stream_id, 0)` runs N+1 `get_replicas_with_liveness` queries.
  - `MetadataStore::connect` hardcodes `max_connections(10)`, while every Primary sends `UpdateExtentProgress` every 5s per active stream, each opening a transaction with `SELECT epoch FROM stream WHERE stream_id = ? FOR UPDATE`.
- **Proposed Solution:**
  - Add migration indexes: `idx_state_sealed_at (state, sealed_at)`, `idx_state_ready (state, primary_ready)`, `idx_stream_end_offset (stream_id, end_offset)`, and `idx_node_addr (addr)`.
  - Replace the N+1 replica query in `describe_stream_extents` with a single `JOIN` or batch lookup.
  - Make `mysql_max_connections` configurable (default e.g. 32–64), and make `record_extent_progress` a single lock-free `UPDATE extent SET end_offset = ? WHERE stream_id = ? AND extent_id = ? AND epoch = ? AND state = 1 AND end_offset < ?` (without `FOR UPDATE` on `stream`).

---

### 12. Stream Manager Ephemeral Socket Churn ForwardFlushed Abort Race and Blocking Startup Reconciliation
- **Status:** Open (P1 — Control Plane Networking)
- **Files:**
  - `components/stream-manager/src/store.rs` (`seal_extent_node_static`, `report_extents_from_node_static`, `register_primary`, `spawn_seal_phase2_commits`, `broadcast_forward_flushed`, `send_flush_extent_to_all_replicas`, `reconcile_on_startup`)
  - `components/stream-manager/src/lib.rs` (`StreamManager::start`)
- **Problem:**
  - `StreamManagerStore` has no connection pool to ExtentNodes; every control RPC dials a fresh TCP connection, spawns reader/writer tasks, sends 1 frame, and drops the client (`TIME_WAIT` socket churn during failovers and flushes).
  - `broadcast_forward_flushed` calls `c.send_frame_no_response(frame).await`, sleeps `10ms`, and drops `StreamClient` — whose `Drop` calls `_writer_handle.abort()`. Under >10ms scheduling or network jitter, `ForwardFlushed` is aborted before being written to the socket, leaving Secondaries unable to evict flushed extents until TTL expiry.
  - `StreamManager::start` binds the TCP listener (causing K8s `tcpSocket` readiness probes to pass) and then awaits `reconcile_on_startup()` sequentially across all active streams (up to 2s timeout per stream on unreachable ENs) before spawning `Server::run()` or `run_heartbeat_checker()`.
- **Proposed Solution:**
  - Maintain a pooled `HashMap<String, Arc<StreamClient>>` inside `StreamManagerStore` (and either await an ACK for `ForwardFlushed` or send over persistent pooled writers).
  - Spawn `Server::run()` before running `reconcile_on_startup()` concurrently with bounded parallelism.

---

### 13. Empty Zero-Record Sealed Extents Loop Indefinitely in Stale Flush Scanner
- **Status:** Open (P1 — Disaster Recovery Flush)
- **Files:**
  - `components/stream-manager/src/metadata.rs` (`bump_epoch_and_seal_allocate`, `get_stale_sealed_extents`)
  - `components/stream-manager/src/store.rs` (`flush_stale_extents`)
  - `components/extent-node/src/store/seal.rs` (`handle_seal`, `handle_flush_extent`)
- **Problem:** Secondaries create extents lazily on the first `Forward` (`ForwardInitExtent`). If a Primary dies or restarts while an active S3 extent has 0 records (`start_offset == end_offset`), fallback seal transitions the extent to `ExtentState::Sealed` in MySQL, while no surviving Secondary holds the stream/extent in memory to upload it or emit `UpdateExtentFlushed`. Once `sealed_at` ages past `flush_staleness_threshold_ms` (5m), `flush_stale_extents` queries and dispatches `FlushExtent` RPCs for every such 0-record extent every 3 seconds forever.
- **Proposed Solution:**
  - Transition 0-record sealed extents (`start_offset == end_offset`) directly to `ExtentState::Flushed` (`s3_key = NULL`, `flushed_at = NOW(3)`) in `bump_epoch_and_seal_allocate`, and add `AND e.start_offset < e.end_offset` to `get_stale_sealed_extents`.

---

### 14. Unauthenticated Plaintext RPC and Default-Disabled Helm NetworkPolicy
- **Status:** Open (P1 — Security, extends [#2](#2-production-observability--transport-security-checklist))
- **Files:**
  - `components/server/src/handler.rs`
  - `components/stream-manager/src/store.rs` (`handle_connect`, `handle_disconnect`)
  - `deploy/helm/lake-stream/values.yaml` (`networkPolicy.enabled`)
- **Problem:** RPC ports (`:9800`, `:9801`) and metrics (`:9811`) accept unauthenticated plaintext TCP connections, and `deploy/helm/lake-stream/values.yaml` defaults `networkPolicy.enabled` to `false`. Any pod or host with network reachability can send spoofed `Connect` (hijacking a node's advertised address) or `Disconnect` (forcing false dead-node failovers), seal streams, or read stream data.
- **Proposed Solution:**
  - Default `networkPolicy.enabled: true` in production Helm values (with explicit `clientNamespaceSelector` and egress CIDRs) or deploy behind an mTLS service mesh, and add optional shared-secret / mTLS authentication (`tokio-rustls`) on RPC handshakes.

---

### 15. Quarantined Secondary Under RF 3 Never Self-Heals Without Unrelated Failover
- **Status:** Open (P2 — Replication Self-Healing)
- **Files:**
  - `components/extent-node/src/store/forward.rs`
  - `components/stream-manager/src/heartbeat_checker.rs` (`check_expired_and_recover`)
- **Problem:** Under `RF >= 3`, if one Secondary drops a replication frame (e.g. transient slow link hitting `DownstreamSender`'s 32 MiB cap) and quarantines the epoch, `Primary + remaining Secondary` continue meeting write quorum indefinitely. Because the quarantined Secondary still heartbeats `Alive` to SM, `heartbeat_checker` observes `3/3` alive replicas and never advances the epoch, leaving the stream permanently degraded at `RF - 1` until an unrelated node failure occurs.
- **Proposed Solution:**
  - Report quarantined `(stream_id, epoch)` pairs from ExtentNodes to StreamManager (or trigger a rate-limited seal-and-new request from Primary/Secondary) so SM rotates the epoch and restores full `RF` redundancy.

---

### 16. Redundant Triple Primary Seal Timeout Stalls Failover and Risks Lease Expiry
- **Status:** Open (P2 — Failover Latency)
- **Files:**
  - `components/stream-manager/src/store.rs` (`seal_and_advance_epoch`, `resolve_committed_offset`)
  - `components/stream-manager/src/heartbeat_checker.rs` (`run_heartbeat_checker`, `check_expired_and_recover`)
- **Problem:** `seal_and_advance_epoch` calls `seal_extent_node_static(&primary_addr)` with full 500ms connect / 2,000ms request timeout (omitting the 100ms Primary Prepare fast-fail specified in `docs/design.md`), then on error calls `resolve_committed_offset`, which tries `primary_addr` a second time (100ms) and then includes `primary_addr` a third time inside `future::join_all(seal_futures)` (up to another 2,000ms — ~4.1s total per stream when Primary is `SIGSTOP`ped). Because `check_expired_and_recover` loops over streams sequentially on the same task that renews the 10s leadership lease, failing over >= 3–5 streams on a frozen Primary can overrun the 10s lease.
- **Proposed Solution:**
  - Apply the 100ms timeout to the initial Primary `SealExtentNodePrepare`, exclude `primary_addr` from fallback `seal_futures` once it already failed, renew SM leadership on an independent background ticker, and bound-parallelize stream failovers in `check_expired_and_recover`.

---

### 17. Missing StreamManager Metrics Dead Timeout Configs and Unreachable Flushed Extent Gauge
- **Status:** Open (P2 — Observability & Configuration)
- **Files:**
  - `components/stream-manager/`
  - `components/common/src/config.rs` (`StreamManagerConfig`) & `conf/stream-manager.toml`
  - `components/extent-node/src/extent.rs` (`Extent::state`) & `components/extent-node/src/stream.rs` (`Stream::resource_stats`)
- **Problem:**
  - `StreamManager` has no Prometheus `/metrics` or `/healthz` HTTP server and exports zero OTLP metrics (no visibility into `sm_is_leader`, failover/seal counts & latencies, unready extents, stale flushes, or MySQL query latency).
  - `StreamManagerConfig::{connect_timeout_ms, request_timeout_ms}` are never read by `StreamManager` (dead config), and `conf/stream-manager.toml` documents misnamed keys (`rpc_connect_timeout_ms` / `rpc_request_timeout_ms`).
  - `Extent::state()` only ever returns `Active` or `Sealed` (never `Flushed`), making the `ExtentState::Flushed` match arm in `Stream::resource_stats()` unreachable so `en_extents_total{state="flushed"}` always reports `0`.
- **Proposed Solution:**
  - Add Prometheus `/metrics` + `/healthz` and OTLP metrics to `StreamManager`, wire `connect_timeout_ms` / `request_timeout_ms` into `StreamManagerStore` (and fix `conf/stream-manager.toml`), and check `if ext.is_flushed()` before matching `ext.state()` in `Stream::resource_stats()`.

---

### 18. Kubernetes Multi-AZ Topology Blindness Concurrent Schema Migrations and Unlocked Builds
- **Status:** Open (P2 — Deployment / CI Hygiene)
- **Files:**
  - `deploy/helm/lake-stream/templates/en-statefulset.yaml`
  - `deploy/helm/lake-stream/templates/sm-deployment.yaml` & `components/stream-manager/src/metadata.rs` (`migrate`)
  - `deploy/Dockerfile` & `.github/workflows/rust.yml`
- **Problem:**
  - `en-statefulset.yaml` populates `AVAILABILITY_ZONE` from a single static `.Values.extentNode.availabilityZone` value (`""` by default), so all pods in a multi-AZ StatefulSet report `az=""` to SM, preventing `Allocator::select_fault_domain_diverse` from spreading replicas across AZs.
  - Deploying `streamManager.replicas: 2` runs Refinery DDL migrations concurrently on startup without a MySQL advisory lock (`GET_LOCK`).
  - Neither `deploy/Dockerfile` nor `.github/workflows/rust.yml` passes `--locked` to `cargo build` / `cargo test`, and CI does not gate on `cargo clippy -- -D warnings` or `cargo fmt --check`.
- **Proposed Solution:**
  - Populate `AVAILABILITY_ZONE` dynamically per pod from the node's `topology.kubernetes.io/zone` label (via init container or cluster admission/env injection), wrap `MetadataStore::migrate()` in MySQL `GET_LOCK('lake_stream_migrate', 30)`, and add `--locked` + `clippy` + `fmt` checks to `Dockerfile` and CI.

---

### 19. Hot-Path Batch Edge Cases IdentityHasher Collisions and Design Doc Drift
- **Status:** Open (P2 — Polish & Documentation)
- **Files:**
  - `components/extent-node/src/store/append.rs` (`handle_append_batch_inner`, `append_split_raw_batch`)
  - `components/common/src/hasher.rs` (`IdentityHasher`) & `components/client/src/lib.rs` (`PendingMap`)
  - `docs/design.md`
- **Problem:**
  - `handle_append_batch_inner` omits `try_resume_deferred_successor_on_stream` on `ExtentSealed` (forcing an unnecessary client SM seal after memory-budget relief when >= 2 `Append`s are server-coalesced).
  - `append_split_raw_batch` (`append.rs:896-897`) uses `?` after the split loop without replying on `response_tx` if primary ownership changed concurrently, leaving the client waiting until `request_timeout`.
  - `IdentityHasher` leaves the upper 32 bits as `0` for `u32` keys; in `std::collections::HashMap` (`StreamClient::PendingMap`, backed by `hashbrown` SwissTable), the top 7 bits (`hash >> 57`) form the `h2` SIMD control-byte tag, causing 100% `h2 == 0` tag collisions across occupied group slots.
  - `docs/design.md` ("S3 Object Layout") still depicts `flags: u16 (reserved, 0)` and fixed 64-record chunks, whereas `s3_codec.rs` sets `S3_FLAG_CHUNK_CRC32 (0x0001)` with per-chunk 4-byte CRC32 prefixes and dynamically halves `index_interval` down to `1` when chunks exceed 32 MiB.
- **Proposed Solution:**
  - Add deferred-successor resume to `handle_append_batch_inner`, send `NotPrimary` before returning in `append_split_raw_batch`, mix `IdentityHasher::write_u32` with a 1-cycle 64-bit Fibonacci multiply (`(i as u64).wrapping_mul(0x9e3779b97f4a7c15)`), and update the S3 layout diagram in `docs/design.md`.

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

---

### R9. Documentation Drift Across `docs/design.md` and `docs/frame-format.md`
- **Status:** Resolved
- **Files:** `docs/design.md`, `docs/frame-format.md`, `docs/blocking.md`
- **Resolution:**
  - Updated all remaining `ForwardFlushed` attributions in `docs/design.md` and `docs/frame-format.md` to reflect Stream Manager as the single authoritative broadcaster.
  - Documented `Read.s3_key`, `SealExtentNodeCommit.request_id` + `SealExtentNodeCommitResp` (`flag=0x03`), and batch write/replication frames (`AppendBatch`, `AppendBatchAck`, `ForwardBatch`) in `docs/frame-format.md`.
  - Synced `docs/design.md` with the `mmap`-backed `ExtentIndex`, sharded `DownstreamPool`, concurrent `s3_flusher`, `PendingAck`-before-forward ordering, intersecting RF≥3 fallback seal quorum + Phase-2 deferred Primary S3 flush, and self-healing `DeferredSuccessor` backpressure recovery.
