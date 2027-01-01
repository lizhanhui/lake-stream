# SQS `StorageClass::S3` Optimization & SlateDB Write-Stall Mitigation Plan

## 1. Context & Problem Statement

### Already Completed on `opt/sqs` (`30ae11f0` → `4162db71`)

Prior optimization rounds already landed and verified on the 5- and 6-node cloud clusters:
- Batched EN payload appends (`PayloadLog::append_batch`) & per-stream `ExtentInfo` cache (`CachedPayloadLog`).
- Guard-validated queue `Name` cache, verified stream cache, and `Guard`/`Header` pass-through.
- True atomic `SendMessageBatch` / `DeleteMessageBatch` + per-queue `QueueCoordinator` coalescing + `commit_epoch` tracking (PS CAS conflicts cut `-99.79%`, down to `0.23%`).
- Parallelized `ReceiveMessage` (`tokio::try_join!` timer + `P` scans, prefetched `P` turn revisions, 32-timer batched draining: P9 timer lag p99 cut `1,518 ms → 844 ms`).
- Universal engine-level `PartitionStore::DeadGapIndex` + SQS `ScanFloors` + O(N) MQTT `purge_generation` (eliminating SlateDB memtable tombstone scan amplification).
- `StorageClass::S3` (`RF >= 3`) support for SQS WAL and payload streams (`4162db71`).

### Remaining Bottlenecks Exposed by `StorageClass::S3`

In our 6-server (`en1..en6.cloud`) × 4-client (`c1..c4.cloud`) cloud benchmarks (`docs/testing/profiling-sqs-history.md` §§4–6), switching from `JournalS3` to `StorageClass::S3` (RF=3) accelerated MQTT QoS 1 by **6.3×** (`22.8k → 145.8k ops/s`) and raw KV puts by **5.6×** (`22.5k → 125.8k ops/s`), yet accelerated SQS by only **+22% to +55%**:

- Single-client batched drain (`S0`): `703 → 855 msg/s` (`+21.6%`, send `5.25 → 3.50 ms`, recv `4.86 → 4.61 ms`, del `3.82 → 3.54 ms`)
- Single-entry pipeline (`S1`, 192w): `6,693 → 10,078 msg/s` (`+50.6%`, broker CPU `52–64%`)
- Pure batched ingress (`S3`, 320w): `73,759 → 113,975 msg/s` (`+54.5%`, `0` errors)
- Batched 50/50 pipeline (`S2`, 192w): degraded to `14,233 msg/s` (`max = 8–19 s` stalls during drain) because `SendMessageBatch` (`~7 ms`) outran `Receive + Delete` (`~15.5 ms`), rapidly crossing SlateDB's `max_wal_flushes_before_l0_flush = 4096` and `l0_max_ssts_per_key = 16` backpressure limits.

By Amdahl's Law, once `S3` lowers storage durability from `~2.0 ms` to `~0.35 ms`, **~65–75% of SQS request time and CPU** is dominated by:
1. **Unbatched KV reads** (`Store::get_many` fires `N` separate `kv.get` RPCs instead of `kv.multi_get`) and **5–8 serial cross-broker KV/EN round-trips** per SQS operation.
2. **Redundant `GET T` lookups** on every `DeleteMessage` / `DeleteMessageBatch`.
3. **10 separate EN payload read RPCs** inside `ReceiveMessage(10)` (holding `QueueCoordinator::commit_lock` the entire time).
4. **Per-request CPU** (daily AWS SigV4 signing key re-derived from raw credentials on every HTTP call; JSON KV metadata serde).
5. **Hardcoded SlateDB L0/compactor settings** in `components/partition-server/src/storage.rs` (`l0_sst_size_bytes = 64 MiB`, `max_wal_flushes_before_l0_flush = 4096`, `l0_max_ssts = 24`, `l0_max_ssts_per_key = 16`, `l0_flush_parallelism = 4`, `max_unflushed_bytes = 1 GiB`, `compactor_poll_interval = 1 s`, `max_concurrent_compactions = 4`) that cannot be tuned per workload to prevent write stalls under high-rate `S3` WAL churn.

---

## 2. Target Architecture & Request Flow

```mermaid
flowchart LR
    subgraph before [Current S3 Hot Path]
        B_Q[GET Q] --> B_H[GET H]
        B_H --> B_M["10x GET M (10 RPCs)"]
        B_M --> B_EN["10x EN read (10 RPCs)"]
        B_EN --> B_F[GET F]
        B_F --> B_WB[write_batch]
    end

    subgraph after [Optimized S3 Hot Path]
        A_QHF["1x multi_get(Q, H, F)"] --> A_SCAN["Parallel SCAN T/D/V + P"]
        A_SCAN --> A_M["1x multi_get(M_0..M_9)"]
        A_M --> A_EN["1x contiguous EN read_extent_bounded"]
        A_EN --> A_WB["write_batch (cached F rev)"]
    end
```

---

## 3. Workstream A — Expose SlateDB Tuning Config to Mitigate Write Stalls

Expose focused, validated, optional SlateDB tuning knobs under `[partition.slatedb]` (or flat `partition.slatedb_*` dotted keys) in `BrokerConfig` (`conf/lake-broker.toml`), plumbed cleanly through `PartitionConfig` → `HostConfig` → `RangeConfig` → `open_db` (`components/partition-server/src/storage.rs`).

### 3.1 Proposed Config Surface (`SlateDbConfig`)

Add a cohesive `#[derive(Debug, Clone, Deserialize, PartialEq, Eq)]` struct `SlateDbConfig` in `components/partition-server/src/storage.rs` (re-exported by `partition-server` and embedded via `#[serde(default)] pub slatedb: SlateDbConfig` in `PartitionConfig` in `components/broker-core/src/partition.rs`):

| Config Key (`partition.slatedb.*`) | Type | Default | Valid Range | Write-Stall Mitigation Role |
| --- | --- | ---: | --- | --- |
| `l0_sst_size_bytes` | `usize` | `67_108_864` (64 MiB) | `1 MiB ..= 512 MiB` | Active memtable freeze threshold; larger values reduce L0 file count and COS PUT overhead under sustained load. |
| `max_wal_flushes_before_l0_flush` | `u64` | `4_096` | `64 ..= 1_000_000` | **Primary `S3` stall culprit**: every PS group-commit wave is 1 WAL flush; raising to `32_768–65_536` stops high-rate `S3` shards from freezing tiny L0 SSTs every few seconds and hitting `l0_max_ssts_per_key`. |
| `l0_max_ssts` | `usize` | `24` | `1 ..= 512` | Global L0 SST cap before flusher pauses new L0 uploads. |
| `l0_max_ssts_per_key` | `usize` | `16` | `1 ..= l0_max_ssts` | Per-key overlapping L0 cap driving L0 backpressure; raising (e.g. `32`) absorbs bursty write waves while compactor catches up. |
| `l0_flush_parallelism` | `usize` | `4` | `1 ..= 32` | Concurrent immutable-memtable SST upload workers to S3/COS. |
| `max_unflushed_bytes` | `usize` | `1_073_741_824` (1 GiB) | `16 MiB ..= 8 GiB` | Total in-memory unflushed WAL + immutable memtable bytes before writer backpressure pauses `db.write()`. |
| `compactor_poll_interval_ms` | `u64` | `1_000` | `100 ..= 60_000` | How quickly the embedded compactor detects new L0 SSTs; lowering (e.g. `250–500 ms`) drains L0 faster under bursty `S3` load. |
| `max_concurrent_compactions` | `usize` | `4` | `1 ..= 32` | Parallel compaction tasks merging L0 SSTs into sorted runs. |

### 3.2 Plumbing & Validation Details

1. **`components/partition-server/src/storage.rs`**:
   - Define `pub struct SlateDbConfig` with `Default` matching current hardcoded production values (`l0_sst_size_bytes = 64 MiB`, `max_wal_flushes_before_l0_flush = 4096`, `l0_max_ssts = 24`, `l0_max_ssts_per_key = 16`, `l0_flush_parallelism = 4`, `max_unflushed_bytes = 1 GiB`, `compactor_poll_interval_ms = 1000`, `max_concurrent_compactions = 4`) plus `SlateDbConfig::validate(&self) -> Result<()>`.
   - Add `pub slatedb: SlateDbConfig` to `RangeConfig`.
   - Apply `config.slatedb` fields to both `CompactorOptions` and `Settings` inside `open_db` (both managed-epoch and unmanaged branches, lines 389–423).
2. **`components/partition-server/src/host.rs`**:
   - Add `pub slatedb: SlateDbConfig` to `HostConfig` and copy it into `RangeConfig` when loading ranges.
3. **`components/broker-core/src/partition.rs`**:
   - Add `#[serde(default)] pub slatedb: SlateDbConfig` to `PartitionConfig`, validate it in `PartitionConfig::validate()`, and forward it in `host_config()`.
   - Update `conf/lake-broker.toml` Section 2 with commented defaults for `partition.slatedb.*` (keeping `shipped_broker_config_parses_and_validates` passing).
   - Note: `PartitionConfig` uses `#[serde(default, deny_unknown_fields)]`, and `SlateDbConfig` also uses `#[serde(default, deny_unknown_fields)]` so typos fail fast on startup.
4. **Metrics visibility (`components/partition-server/src/store.rs` & `broker-core/src/metrics`)**:
   - Ensure `db.metrics()` or existing `lake_ps_shard_await_durable_max_us` / `l0_flushes_total` clearly surface write-stall latency and L0 flush activity during profiling.

---

## 4. Workstream B — `protocol-sqs` Hot-Path Optimizations (Removing the Non-Storage Floor)

All optimizations strictly preserve SQS fencing (`check(Q, guard.rev)` + `put(H, h.rev)`), FIFO ordering/deduplication, DLQ transfer safety, receipt HMAC validation, and `run-isolated.sh` fault qualification invariants.

### 4.1 Phase 1: True `kv.multi_get` & `[Q, H, F]` Coalescing (`-60%` to `-80%` KV RPCs, `-2` serial RTTs)

- **`components/protocol-sqs/src/queue/store.rs`**:
  - Replace `Store::get_many`'s `try_join_all(keys.map(|k| self.get(k)))` with chunked calls to **`self.kv.multi_get(chunk)`** (chunk size `<= 512`, well under `router.rs`'s `1024`-key and `4 MiB` limits).
  - Add a small typed helper `get_raw_many(&self, keys: &[Key]) -> Result<Vec<Option<Record>>>` so heterogeneous keys (`[Q, H, F/""]`) can be fetched in **one single `multi_get` RPC** and decoded into `(Version<Guard>, Version<Header>, Option<Version<Tenant>>)`!
- **`components/protocol-sqs/src/queue/directory.rs` & `dispatch.rs`**:
  - Extend `resolve_with_guard` (or add `resolve_hot`) so when `(account, name)` hits `resolved_names`, it fetches `[Q, H, F/""]` in **one `multi_get` RPC** on the queue's shard!
  - Pass `Prefetched { guard, header, default_tenant }` into `send_with_guard`, `send_batch`, `poll_claim_with_guard`, `ack_with_guard`, and `delete_batch`.
- **`components/protocol-sqs/src/queue/delivery/mod.rs` & `batch.rs`**:
  - Add `prefetched_tenants: BTreeMap<String, Option<Version<Tenant>>>` to `Decision` (just like `turn_revs`), populated whenever `commit_epoch` has not changed since the prefetch!
  - In `Decision::finish()`, use `prefetched_tenants` directly instead of issuing `GET F/{tenant}` — **0 post-append KV reads on uncontended `Send`**, and **0 `GET F` on `Receive`/`Delete`**!
  - **Net RTT reduction**:
    - `SendMessage` / `SendMessageBatch(10)`: **5 RTTs → 3 RTTs** (`1 multi_get` + `1 EN append` + `1 write_batch`).
    - `ReceiveMessage(10)`: **-2 serial RTTs** + `10× GET M` collapsed into **1 `multi_get`**.

### 4.2 Phase 2: Eliminate `GET T` on `DeleteMessage` & `DeleteMessageBatch` (`-1` full RTT, `-10..48` KV reads)

- **`components/protocol-sqs/src/queue/delivery/mod.rs` & `batch.rs`**:
  - Invariant verified in `delivery/mod.rs` & `transfer.rs`: `T` (`index(g, b'T', m.sent, m.id)`) is written once when `Message` is created, never modified, and deleted once when `Message` is erased — always inside an atomic `Decision` fenced by `check(Q, guard.rev)`, `put(H, h.rev)`, and `delete(M, m.rev)` (plus `delete(position, m.rev)`).
  - Replace `let entry = self.required::<Uuid>(t_key).await?; d.ops.push(delete(t_key, entry.rev));` in `Store::erase()` and `commit_delete_wave()` with **`d.ops.push(Mutation::delete(t_key))`**.
  - Because `delete(M, v.rev)` and `put(H, h.rev)` atomically fence every concurrent edit/delete of that message, an unconditional `Mutation::delete(t_key)` in the same `write_batch` cannot remove any unrelated row and rolls back automatically on CAS conflict.
  - Combined with Phase 1 (`multi_get([H, F/"", M_0..M_k])`), **`DeleteMessageBatch(10)` drops from 24 KV RPCs / 5 serial RTTs → 2 KV RPCs / 2 RTTs**!

### 4.3 Phase 3: Contiguous Batch ExtentNode Reads in `ReceiveMessage` (`10 EN RPCs → 1 EN RPC`)

- **`components/protocol-sqs/src/queue/payload.rs` & `delivery/claim.rs`**:
  - Add `PayloadLog::read_batch(&self, stream, queue, generation, items: &[(Uuid, &Pointer)]) -> Result<Vec<Value>>` with a default `try_join_all` fallback (preserving all mock `Log` unit tests unchanged).
  - On `CachedPayloadLog`:
    - Group consecutive items whose `(pointer.offset)` values form a contiguous stride-1 run (`p[i+1].offset == p[i].offset + 1`) covered by the same cached `ExtentInfo` (with total bytes `<= 4 MiB`).
    - Issue **ONE** `client.read_extent_bounded(target, &extent, Offset(run_start), run_len as u32, max_bytes)` RPC for the entire contiguous run (the exact common case for `SendMessageBatch(10)`!).
    - Validate `committed_end()`, exact offset/span/length, and `pointer.decode()` (SHA-256 + CBOR + queue/gen/id) for every record in the run.
    - If any run is short, spans an extent boundary, or fails validation/I/O, evict the cached extent and fall back cleanly to per-item `self.read(...)` (preserving 100% of rollover, failover, and cold S3 read behavior!).
  - **Impact**: cuts `ReceiveMessage(10)` EN read RPCs by up to **10×** and cuts `QueueCoordinator::commit_lock` hold time by **~2–3×**.

### 4.4 Phase 4: Cache Derived AWS SigV4 Daily Signing Keys (`components/protocol-sqs/src/auth/mod.rs`)

- Currently `Auth::verify()` calls `aws_sigv4::sign()` from raw `Credentials` on every single HTTP request, recomputing the 4-step HMAC-SHA256 key derivation (`HMAC("AWS4"+secret, YYYYMMDD) → region → "sqs" → "aws4_request"`) and rebuilding `SigningParams` on every call.
- Implement a clean constant-time local SigV4 verifier (or cache derived `(access_key, yyyymmdd)` 32-byte signing keys in `Auth` with a small `RwLock<HashMap<(String, [u8; 8]), hmac::Key>>` using `aws_lc_rs::hmac`, validating against all existing `auth::tests` SDK vectors!).
- Keep the exact same canonicalization, header/path/query/body-hash/authority/skew validation rules and zero-secret logging guarantees; verify all existing `auth::tests` and live Boto3/Rust SDK tests pass identically.

### 4.5 Phase 5: Configurable SQS Admission Limits & Codec-Aware Response Charging

In `R5` (`260w`) and `S4` (`72w × 10 × 64 KiB`), brokers with `20–30%` CPU still rejected requests with `RequestThrottled` due to hardcoded constants in `components/protocol-sqs/src/lib.rs:30-33` and `claim.rs:69`:
- **`ACTIVE = 128` (`64`/account/broker)** and **`OUTBOUND = 112 MiB` (`56 MiB`/account/broker)** are compile-time constants. Expose optional `[sqs]` fields `max_active_requests` (default `128`, range `16..=4096`) and `max_outbound_bytes` (default `112 MiB`, range `16 MiB..=1 GiB`) in `SqsConfig` (`components/broker-core/src/config/sqs.rs`) so operators sizing `8C32G+` nodes can lift artificial throttling without rebuilding.
- **`Message::charge()`** (`components/protocol-sqs/src/queue/delivery/claim.rs:69`) currently reserves `pointer.length * 8 + 65_536` (`~5.9 MiB` for a `640 KiB` 10-message batch) to cover worst-case XML entity escaping — even for JSON `application/x-amz-json-1.0` responses where actual encoded size is `~1.05–1.2×` (and `server/mod.rs:274` already checks the exact final encoded body length!). Use a tighter codec-aware multiplier (`* 2 + 16_384` for JSON, keeping `* 8 + 65_536` for XML/Query when `enable_query` is used) while keeping the final exact-size `reserve_response(response.body().len())` guard intact.

### 4.6 Phase 6 (Data-Driven Follow-Up): Compact Binary KV Metadata Codec & Route Affinity

- **Compact binary KV codec (`components/protocol-sqs/src/queue/store.rs`)**: Currently `Version::decode` / `put` uses `serde_json` for `Message`, `Header`, `Tenant`, `Guard`, `Name`. If `perf` after Phases 1–5 still shows `serde_json` in the top 10% of broker CPU or WAL bytes, replace `serde_json` in place with `ciborium` (already a direct dependency of `protocol-sqs`) — no backwards-compatibility shim needed while still in development phase.
- **Future architectural option — Queue-owner route affinity**: On a 6-node cluster, `5/6` (`83%`) of SQS requests currently hop over TCP from the ingress broker to the PS range owner. Adding optional ingress-to-owner forwarding or consistent-hash client routing removes that internal hop once Phases 1–5 are exhausted.

---

## 5. Verification & Cloud Benchmark Plan

1. **Benchmark Harness Improvement (`examples/sqs_cluster_bench.rs`)**:
   - Add `--producer-pct <1..=99>` (default `50`, allowing e.g. `--producer-pct 33` for `1:2` producer:consumer ratio in `pipeline` mode) so `S3` SQS pipeline benchmarks measure true steady-state balanced throughput without artificially starving consumers.
2. **Unit & Contract Tests**:
   - `cargo test --locked -p partition-server -p broker-core -p protocol-sqs`
   - New unit tests:
     - `SlateDbConfig` default/validation/TOML round-trip tests in `broker-core` (`config/sqs/tests.rs` & `partition::tests`) and `partition-server` (`storage::tests`).
     - `CachedPayloadLog::read_batch` contiguous run + partial/boundary fallback tests in `protocol-sqs/src/queue/payload.rs`.
     - `Store::get_many` chunked `multi_get` and `DeleteMessageBatch` without `GET T` tests in `protocol-sqs`.
     - `Auth::verify` cached signing-key tests against independent SDK vectors in `protocol-sqs/src/auth/tests.rs`.
   - `cargo test --locked -p protocol-sqs --lib sdk_ -- --ignored --skip sdk_java_and_javascript`
   - `bash tests/sqs/sdk/run-isolated.sh` (all 6 isolated fault, recovery, FIFO, DLQ, and unified-broker tests must pass with `0` failures and timer lag p99 `< 1 s`).
3. **Code Quality Guardrails**:
   - `cargo fmt --check`
   - `cargo clippy --locked -p partition-server -p broker-core -p protocol-sqs --all-targets -- -D warnings`
   - Verify every modified `.rs` file remains `< 1,000` lines (note `components/protocol-sqs/src/queue/delivery/mod.rs` is currently `895` lines — extract timer-draining helpers into `delivery/timers.rs` proactively if edits push it past `~900` lines!).
4. **6-Server × 4-Client Cloud Re-Benchmark (`en1..en6.cloud` + `c1..c4.cloud`, `StorageClass::S3` & `JournalS3`, RF=3)**:
   - Configure `partition.l0_flush_interval_secs = 30`, `partition.slatedb.max_wal_flushes_before_l0_flush = 65536`, `partition.slatedb.l0_max_ssts = 48`, `partition.slatedb.l0_max_ssts_per_key = 32`, `partition.slatedb.compactor_poll_interval_ms = 250`, `partition.slatedb.max_concurrent_compactions = 8`.
   - Re-run `S0`, `S1`, `S2` (both 50/50 and balanced 1:2 producer:consumer split!), `S3`, and `S4` on `S3` and `JournalS3`, capturing per-host CPU, `perf report`, and `lake_ps_shard_*` telemetry.
   - **Success Criteria**:
     - Zero L0 write-stall cliffs (`max < 500 ms` instead of `8–19 s`) in `S2` / `S2b`.
     - `S0` (`1q, 1w, 10e`) `S3` latency reduced by `>= 25%` (`> 1,100 msg/s`).
     - `S1` (`1e` pipeline) `S3` throughput improved from `10.1k` → **`15k–20k+ msg/s`**.
     - `S2` (`10e` pipeline) `S3` sustained throughput improved from `14.2k` → **`60k–100k+ msg/s`** with `0` errors and `0` unreconciled.
     - `S3` (`10e` send-only) `S3` throughput improved from `114k` → **`150k+ msg/s`**.
   - Record all before/after results in `docs/testing/profiling-sqs.md`.
