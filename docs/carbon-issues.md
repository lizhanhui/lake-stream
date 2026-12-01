# Open Issues from Production-Readiness Review (`CARBON`) at `3e426de`

## Scope and Verdict

Reviewed: `develop` at `3e426de` (Helm chart `0.12.0`, including `c1a4725` *"Simplify cold-path lifecycle and recovery without hot-path regression"*, `3c0e20a`, and `3e426de`). Review basis: `docs/design.md`, `docs/frame-format.md`, all workspace crates (`common`, `rpc`, `server`, `client`, `extent-node`, `stream-manager`), SQL migrations, and `deploy/helm/lake-stream`.

**Verdict: NO-GO for production rollout.** Two P0 data-correctness defects and eight P1 availability, durability, scalability, and deployment blockers are open.

Baseline checks verified at `3e426de`:

| Check | Result |
| --- | --- |
| `cargo fmt --all -- --check` | Passed |
| `cargo clippy --locked --workspace --all-targets -- -D warnings` | Passed (0 warnings) |
| `cargo test --locked --workspace --lib` | 227 passed, 0 failed |
| `helm lint deploy/helm/lake-stream` | Passed |

Severity definitions:
- **P0**: Write/read data-correctness blocker (shadowed acknowledged records, silent read truncation, or divergent committed history).
- **P1**: Production blocker affecting availability, durability, rolling restarts, scalability, security, or startup configuration.
- **P2**: Protocol fencing edge case, operational/retention gap, or documentation drift.

Each issue below is scoped as a self-contained unit so they can be fixed and verified one-by-one.

---

## P0 — Data-Correctness Blockers

### `CARBON-001` — P0: Unacknowledged `UpdateExtentProgress` and non-quorum `reconcile_on_startup` leave overlapping `Sealed` extent ranges after fallback seal

- **Status:** `[x]` Fixed
- **References:**
  - `components/stream-manager/src/metadata.rs:595-713` (`bump_epoch_and_seal_allocate`)
  - `components/stream-manager/src/metadata.rs:1785-1836` (`record_extent_sealed`)
  - `components/stream-manager/src/metadata.rs:1854-1877` (`record_extent_progress`)
  - `components/stream-manager/src/metadata.rs:2070-2140` (`reconcile_extents`)
  - `components/stream-manager/src/metadata.rs:1248-1305` (`seek_extent`)
  - `components/extent-node/src/store/mod.rs:467-481` (`snapshot_active_extents`)
  - `components/extent-node/src/stream.rs:1057-1071` (`Stream::report_extents`)
  - `components/stream-manager/src/lib.rs:95` (`reconcile_on_startup`)
  - `components/extent-node/src/store/seal.rs:500-646` (`handle_seal_commit`)

**Mechanism:**
`c1a4725` deleted unreplicated-rollover `DELETE` pruning and downward clamping in `bump_epoch_and_seal_allocate` under the assumption (`metadata.rs:596-600`, `docs/design.md:36`) that quorum-gated autonomous seals prevent MySQL from ever recording extents or offsets ahead of surviving Secondaries. Two live code paths violate that assumption:

1. **Unacknowledged `UpdateExtentProgress`:** Once `E1 [0, 100)` reaches write quorum and rolls over to `E2`, `UpdateExtentSealed(E1 -> E2)` records `E1` as `Sealed [0, 100)` and inserts `E2` (`extent_id = 2, start_offset = 100, end_offset = 100, state = Active, primary_ready = 1`). If `Primary -> Secondary` stalls before the Secondary receives `E2` while the Primary appends unacknowledged records `[100, 110)` locally, `snapshot_active_extents()` reports `stream.max_offset().0` (`110`) every 5s, and `record_extent_progress` updates `E2.end_offset = 110` in MySQL without quorum.
2. **Non-quorum `reconcile_on_startup`:** Every starting SM replica calls `reconcile_on_startup()` unconditionally (`components/stream-manager/src/lib.rs:95`, without holding the leadership lease). `Stream::report_extents()` (`stream.rs:1057-1071`) reports locally sealed extents on the Primary **without checking `e.is_quorum_sealed()`** (and reports `end_offset = 0` for `Active` extents even when `start_offset > 0`, regressing `SM::QueryOffset` to `0`), persisting non-quorum `Sealed` rows into MySQL.

When the Primary subsequently crashes or exceeds the `100ms` Phase 1 probe timeout, Secondary fallback resolves `(E1, end_offset = 100)`. In `bump_epoch_and_seal_allocate`:
- Step 3a updates only `extent_id = 1` (`E1`).
- Step 3b (`metadata.rs:684-696`) transitions `E2` from `Active` to **`Sealed [100, 110)`** without clamping or pruning.
- Step 3c (`WHERE start_offset = end_offset`) skips `E2` (`100 != 110`).
- Step 5 allocates the Epoch-1 successor **`E3` at `[100, ...)`**.

The same exposure exists in `reallocate_unready_epoch` (`components/stream-manager/src/store.rs:1855`).

**Impact:**
- `E2` (`Sealed [100, 110)`, `primary_ready = 1`) overlaps `E3` (`Active [100, ...)`). `seek_extent` (`ORDER BY extent_id ASC LIMIT 1`) routes reads at `[100, 110)` to `E2` instead of `E3`, shadowing acknowledged Epoch-1 writes.
- If the old Primary died, Secondaries lack `E2`, so reads of `[100, 110)` fail with `InternalError` forever and `flush_stale_extents` retries DR `FlushExtent(E2)` every 3s indefinitely.
- If the old Primary merely timed out the `100ms` probe (still alive), Phase 2 `SealExtentNodeCommit` was sent only for `E1`, leaving `E2` unsealed/untruncated on the old Primary — `ClusterClient::read` serves discarded unacknowledged Epoch-0 data instead of Epoch-1 acknowledged data, and `flush_stale_extents` causes the old Primary to canonically upload discarded `E2` to S3.

**Required remediation:**
1. In `bump_epoch_and_seal_allocate`, `DELETE` (or collapse to empty `[effective_end_offset, effective_end_offset)`) any un-`Flushed` extent in `expected_epoch` with `extent_id > effective_sealed_eid` (or `start_offset >= effective_end_offset`), and clamp `end_offset = GREATEST(start_offset, LEAST(end_offset, effective_end_offset))` on remaining `Sealed` extents in `expected_epoch`. If any `Flushed` row in `expected_epoch` has `end_offset > effective_end_offset`, clamp `effective_end_offset` upward so offsets are never reused.
2. In `ExtentNodeStore::handle_seal_commit`, also seal/truncate at `0` records any in-memory extent of `epoch` with `id > extent_id` so a slow live old Primary cannot serve discarded successor extents.
3. In `Stream::report_extents`, report `ExtentState::Sealed` only when `e.is_quorum_sealed()` (otherwise `ExtentState::Active` with `end_offset = e.start_offset.0`), and run startup reconciliation only on the SM lease holder.

**Acceptance criteria:**
- Deterministic integration tests (`RF = 2` and `RF = 3`, `S3` and `Memory`): Primary rolls `E1 -> E2`, `UpdateExtentSealed` commits, `UpdateExtentProgress` (and/or `reconcile_on_startup`) advances `E2`, `E2` forwards are dropped, and seal runs under (a) killed Primary, (b) restarted Primary, and (c) slow (`> 100ms`) live Primary.
- Verify strictly disjoint, monotonic extent ranges in MySQL, `ClusterClient::read` returning Epoch-1 acknowledged records at the rollover boundary, and zero stuck stale sealed extents.

---

### `CARBON-002` — P0: Lagging or quarantined Secondary returns `Ok(vec![])` on `Sealed` / `Active` reads, causing `ClusterClient::read` to silently drop committed records

- **Status:** `[x]` Fixed
- **References:**
  - `components/extent-node/src/stream.rs:944-985` (`Stream::read`)
  - `components/extent-node/src/extent.rs:1412-1431` (`Extent::readable_count`, `next_offset`)
  - `components/extent-node/src/store/read.rs:9-99` (`ExtentNodeStore::handle_read`)
  - `components/client/src/lib.rs:1503-1532` (`ClusterClient::read`)
  - `components/client/src/lib.rs:1536-1704` (`ClusterClient::read_single_extent`)

**Mechanism:**
When a Secondary (`S1`, `role = 1`) drops a `Forward` frame at offset `60` (e.g., transient congestion or `DownstreamSender` full), it quarantines `(stream_id, epoch)` in `forward_quarantine` while continuing to heartbeat `Alive` (`is_alive = true`). Under `RF = 3`, `Primary + S2` form a valid write quorum and commit `[60, 100)`. When `Extent 1` seals at `end_offset = 100` (`SealExtentNodeCommit` / `FlushExtent`), `S1` sets `extent.limit = 100` while its local `committed_offset` remains `60`, so `extent.next_offset()` (`start_offset + committed.min(limit)`) evaluates to `60`.

When `Stream::read(Extent 1, offset = 60, count = 40)` runs on `S1` (`stream.rs:970`):
```rust
if offset.0 < extent.start_offset.0 || offset.0 >= end_offset {
    return Ok(Vec::new());
}
```
`S1` returns **`Ok(Vec::new())` (`ReadResp { count: 0 }`)** instead of an error.

In `ClusterClient::read_single_extent`, `live_addrs` orders alive replicas by `role`. If Primary died (`live_addrs = [S1, S2]`, so `S1` is queried first) or Primary takes `> DEFAULT_HEDGE_DELAY` (`10ms`) so the hedged read hits `S1`, `S1` answers in `< 1ms` with `Ok(vec![])`. `read_single_extent` returns `Ok((vec![], ExtentState::Sealed))` without trying `S2`, and `ClusterClient::read` hits `if msgs.is_empty() { break; }`.

**Impact:**
Consumers silently observe premature end-of-stream and lose committed records `60..100` (plus all subsequent extents `100..`) with no error, even though healthy `S2` (or `Primary` / S3) holds all committed data.

**Required remediation:**
1. **ExtentNode (`Stream::read` / `handle_read`):**
   - If an extent is sealed (`limit != LIMIT_OPEN`) and `offset.0 < start_offset + limit` while `offset.0 >= committed_offset` (meaning this replica is missing part of the sealed extent's committed range), return an error rather than `Ok(Vec::new())` (allowing `handle_read` to fall through to S3 cold read when `s3_key` is present, or return an RPC error so `ClusterClient` tries another replica).
   - If the extent is `Active` and `self.forwarding_quarantined(stream_id, extent.epoch)` is true when `offset.0 >= committed_offset`, return an error instead of `Ok(Vec::new())`.
2. **Client (`ClusterClient::read_single_extent`):**
   - When `state != ExtentState::Active` (`Sealed` or `Flushed`) and `effective_count > 0` (`offset.0 < extent_info.end_offset`), SM metadata guarantees at least one committed record exists at `offset`. Treat `Ok(msgs)` where `msgs.is_empty()` as an incomplete-replica error and fall back to the remaining replicas (`S2` / S3).

**Acceptance criteria:**
- Unit + integration tests for `RF = 2` (hedged read with slow Primary + quarantined Secondary) and `RF = 3` (killed Primary + quarantined `S1` at `role = 1` + complete `S2` at `role = 2`) across both `Active` and `Sealed` extents, verifying `ClusterClient::read` returns all committed records without gaps or early termination.

---

## P1 — Availability, Durability, Scalability & Deployment Blockers

### `CARBON-003` — P1: Idle S3 streams wedge permanently on Primary failure after `TimeBasedFlush` (`60s`) + `flushed_cache_ttl_secs` (`300s`) eviction

- **Status:** `[x]` Fixed
- **References:**
  - `components/extent-node/src/store/seal.rs:153-183` (`ExtentNodeStore::handle_seal`)
  - `components/extent-node/src/stream.rs:82-90`, `1272-1311` (`EvictedExtentMeta`, `evict_expired_flushed_extents`)
  - `components/extent-node/src/store/append.rs:199-212`, `1320-1332` (`TimeBasedFlush`, `dispatch_seal_outcome`)

**Mechanism:**
With default production settings (`flush_interval_secs = 60`, `flushed_cache_ttl_secs = 300`):
1. Clients write `[0, 100)` to an S3 stream and go idle.
2. After `60s`, `TimeBasedFlush` on Primary seals `E1 [0, 100)` and opens `E2 [100, 100)` locally, sends `ForwardChecksum(E1)` (sealing `E1` on Secondaries), and records `E1 = Sealed/Flushed, E2 = Active` in MySQL. Because `E2` receives 0 writes, `ForwardInitExtent(E2)` is never sent to Secondaries.
3. After `300s` idle, `evict_expired_flushed_extents` removes `E1` from `S.extents` on all Secondaries (unlike `evict_oldest_extents_to`, it has no `extents.len() > 1` guard), leaving `S.extents = []` and `S.evicted_extents = { ExtentId(1) }`.
4. If the Primary subsequently crashes, restarts, or drains during a rollout, SM runs `seal_and_advance_epoch` with `active = E2` (`extent_id_from = ExtentId(2)`). On every Secondary, `handle_seal` finds `active_extent_at_epoch(epoch) == None`, `last_sealed_extent_at_epoch(epoch) == None`, and `evicted_extent_meta(ExtentId(2)) == None` (only `ExtentId(1)` was evicted), returning `ErrorCode::UnknownStream`.

**Impact:**
Every S3 stream idle for `>= 6 minutes` fails `resolve_secondary_seal_quorum` on every retry (`RF = 2` and `RF = 3` alike) if its Primary dies or restarts — permanently bricking the stream for writes.

**Required remediation:**
- Track the latest evicted extent summary `(epoch, extent_id, start_offset, end_offset)` per stream on `StreamInner` (never evicted by the `MAX_EVICTED_EXTENT_META = 1024` FIFO cap for the stream's current epoch).
- In `handle_seal`, when `replicas.get(&stream_id)` confirms replica membership at `epoch` and no in-memory active/sealed extent exists for `epoch`, return the highest evicted extent recorded at `epoch` (and include any evicted extents in `[extent_id_from, sealed_extent_id)` in `predecessors`).

**Acceptance criteria:**
- Integration test (`RF = 2` and `RF = 3`, `StorageClass::S3`) with `flush_interval_secs = 1` and `flushed_cache_ttl_secs = 1`: write records, wait `> 3s` idle so `E1` flushes and TTL-evicts while `E2` is `Active` only on Primary, kill Primary, and verify proactive/client seal succeeds at `end_offset = 100` and new writes + cold reads succeed.

---

### `CARBON-004` — P1: `ExtentNode::stop()` heartbeats for up to `30s` with a closed TCP listener and discards `RF = 1` S3 active-extent data on `SIGTERM`

- **Status:** `[x]` Fixed
- **References:**
  - `components/extent-node/src/lib.rs:302-332` (`ExtentNode::stop`)
  - `components/server/src/handler.rs:155-202` (`Server::run`)
  - `components/extent-node/src/stream_manager_client.rs:171-182` (`StreamManagerClient::stop`)

**Mechanism:**
1. On `SIGTERM`, `ExtentNode::stop()` immediately stops `Server::run()` (closing `TcpListener` and calling `conn_tasks.abort_all()`) at Step 1 (`lib.rs:305`), then waits up to `shutdown_flush_timeout_secs` (`30s`) draining `s3_flusher` at Step 3 (`lib.rs:317-322`), and **only at Step 4 (`lib.rs:324`)** stops `StreamManagerClient` / sends `Disconnect`. Throughout Step 3, `heartbeat_loop` keeps sending `Heartbeat`s every 5s, so SM marks the unreachable node `Alive`, continues placing new `CreateStream` / failover replicas onto it (`Connection refused`), and delays proactive failover of its streams for up to `30s`.
2. `ExtentNode::stop()` never seals active Primary extents before draining `s3_flusher` (`reconcile_unflushed_extents` only processes already-sealed extents), so graceful `SIGTERM` permanently discards all unflushed active-extent data on `RF = 1` S3 streams.

**Impact:**
Up to `30s` write blackhole and placement failures during every graceful ExtentNode shutdown, plus 100% loss of active-extent data on `RF = 1` S3 streams on `SIGTERM`.

**Required remediation:**
- Split `StreamManagerClient` shutdown into (a) `disconnect_heartbeat().await` (called right after closing the TCP listener so SM immediately marks the node `Dead`, stops new placements, and fails over `RF >= 2` streams) and (b) `stop_updates().await` (called after `s3_flusher` finishes so `UpdateExtentFlushed` RPCs still reach SM).
- Before draining `s3_flusher` on graceful shutdown, locally seal non-empty `RF = 1` `StorageClass::S3` Primary active extents (`complete_quorum_seal`) so their data is uploaded to S3 before process exit.

**Acceptance criteria:**
- Integration test: start an `RF = 2` stream and an `RF = 1` S3 stream with slow (`3s`) S3 upload, call `en.stop()`, and verify (a) SM marks the node `Dead` within `< 1s` without waiting for the `3s` S3 upload, and (b) the `RF = 1` S3 active extent's records are sealed, flushed to S3, and marked `Flushed` in MySQL before `stop()` returns.

---

### `CARBON-005` — P1: `RF = 1` S3 sealed extents are excluded from `get_stale_sealed_extents` and dropped on `handle_seal_commit` `flush_tx` saturation

- **Status:** `[x]` Fixed
- **References:**
  - `components/stream-manager/src/metadata.rs:1583-1600` (`get_stale_sealed_extents`)
  - `components/extent-node/src/store/seal.rs:580-646` (`handle_seal_commit`)
  - `components/extent-node/src/store/mod.rs:489-546` (`reconcile_unflushed_extents`)

**Mechanism:**
1. `MetadataStore::get_stale_sealed_extents` hardcodes `AND s.replication_factor > 1` (`metadata.rs:1596`), excluding all `RF = 1` S3 streams from the periodic staleness flush scanner.
2. In `ExtentNodeStore::handle_seal_commit` (`seal.rs:580-639`), `ext.take_seal_flush_pending()` clears `FLAG_SEAL_FLUSH_PENDING`, and if `flush_tx.try_send(...)` fails because the `1024`-slot channel is transiently full, `handle_seal_commit` calls `stream.finish_flush(extent_id)` and **still returns `SealExtentNodeCommitResp` (success)** — causing SM to clear `commit_pending = 0`. Meanwhile `ExtentNodeStore::reconcile_unflushed_extents()` (`store/mod.rs:494`) skips any stream where `is_epoch_sealed` is true or this node is no longer Primary for the new epoch.

**Impact:**
If `flush_tx` is full during `SealExtentNodeCommit` (or SM crashed before flush delegation on `RF = 1`), `RF = 1` sealed extents are never retried by either the EN reconciler or SM's staleness scan, pinning RAM permanently and losing S3 durability.

**Required remediation:**
- Change `AND s.replication_factor > 1` to `AND s.replication_factor >= 1` in `get_stale_sealed_extents`.
- Return an error response from `handle_seal_commit` when `flush_tx.try_send` fails so SM retains `commit_pending = 1` and retries.
- Allow `reconcile_unflushed_extents()` to re-enqueue any local S3 extent where `is_sealed() && is_quorum_sealed() && is_sm_seal_acked() && !is_flushed() && !is_corrupt()` on epochs where this node was Primary (`was_primary_for_epoch` flag on `Extent`).

**Acceptance criteria:**
- Unit + integration tests saturating `flush_tx` during `SealExtentNodeCommit` on an `RF = 1` S3 stream and verifying automatic retry + transition to `Flushed`.

---

### `CARBON-006` — P1: Sequential per-stream `UpdateExtentProgress` RPCs run on Secondaries, report unacknowledged offsets, and head-of-line block lifecycle RPCs at scale

- **Status:** `[x]` Fixed
- **References:**
  - `components/extent-node/src/stream_manager_client.rs:525-536` (`update_session`)
  - `components/extent-node/src/store/mod.rs:467-481` (`snapshot_active_extents`)
  - `components/stream-manager/src/metadata.rs:1854-1877` (`record_extent_progress`)

**Mechanism:**
Every `heartbeat_interval_ms` (`5s`), `StreamManagerClient::update_session` iterates over `store.snapshot_active_extents()` and sends one sequential request-response `UpdateExtentProgress` RPC per stream on the **same single TCP loop** that carries critical `UpdateExtentSealed` and `UpdateExtentFlushed` RPCs:
1. `snapshot_active_extents()` does not filter `primary_replica_at`, so every Secondary also sends redundant progress RPCs (`RF`x amplification).
2. On the Primary, it reports `stream.max_offset().0` (unacknowledged local writes), contributing to `CARBON-001`.
3. At target stream density (`10,000` streams/node per `docs/stream-density.md`), `10,000` sequential RTT + MySQL `UPDATE` calls take `~5–15s` per tick, starving `update_rx.recv()` (`UpdateExtentSealed` / `UpdateExtentFlushed`), stalling S3 flushes and memory eviction, and tearing down the entire `update_session` if any single progress RPC errors (`?` on line 534).

**Required remediation:**
- Restrict `snapshot_active_extents` strictly to Primary streams (`self.primary_replica_at(*k, epoch).is_some()`), report only the quorum-committed offset (`quorum_offset` for `RF >= 2`), and skip streams whose offset has not changed since the last report.
- Batch progress updates into a single `UpdateExtentProgressBatch` frame (or send on a separate low-priority task / piggyback changed offsets), and never abort `update_session` or block `UpdateExtentSealed` / `UpdateExtentFlushed` behind progress reporting.

**Acceptance criteria:**
- Benchmark / test with `5,000+` active idle/warm streams verifying `UpdateExtentSealed -> UpdateExtentAck` p99 latency stays `< 50ms` during a progress tick and zero progress RPCs are emitted by Secondaries or unchanged streams.

---

### `CARBON-007` — P1: `StreamManagerConfig::mysql_url()` interpolates raw credentials without percent-encoding and omits MySQL pool timeouts

- **Status:** `[ ]` Open
- **References:**
  - `components/common/src/config.rs:397-406` (`StreamManagerConfig::mysql_url`)
  - `components/stream-manager/src/metadata.rs:109-142` (`MetadataStore::connect_with_max_connections`)
  - `components/stream-manager/src/metadata.rs:174-182` (`MetadataStore::migrate`)

**Mechanism:**
`StreamManagerConfig::mysql_url()` formats `mysql://{username}:{password}@{host}:{port}/{database}` verbatim without RFC 3986 percent-encoding. Both `sqlx::mysql::MySqlConnectOptions::parse` and Refinery's `mysql_async::Opts::from_url` parse this string as a URI. Any production Secret password containing `@`, `#`, `?`, `/`, `:`, or `%` fails URI parsing and panics `StreamManager::start`. In addition, `MySqlPoolOptions::new()` leaves `acquire_timeout` at sqlx's `30s` default (exceeding `DEFAULT_SM_REQUEST_TIMEOUT_MS = 2s` and `leadership_lease_duration_secs = 10s`).

**Required remediation:**
- Percent-encode `mysql_username` and `mysql_password` in `mysql_url()` (or construct `MySqlConnectOptions` and `mysql_async::OptsBuilder` directly from struct fields without round-tripping through a URI string).
- Configure `.acquire_timeout(Duration::from_secs(3))` and `.idle_timeout(Duration::from_secs(300))` on `MySqlPoolOptions`.

**Acceptance criteria:**
- Unit test verifying `mysql_url()` / `MySqlConnectOptions` / `mysql_async::Opts` cleanly parse usernames and passwords containing `p@ss:w/rd?foo#bar%20`.

---

### `CARBON-008` — P1: `S3Client` lacks HTTP operation/read timeouts (risking permanent flusher deadlock), and Helm `6 GiB` arena cap overflows `8 GiB` pod limit

- **Status:** `[x]` Fixed
- **References:**
  - `components/extent-node/src/s3.rs:37-80` (`S3Client::new`)
  - `components/extent-node/src/s3_flusher.rs:408-470` (`s3_flusher::flush`)
  - `deploy/helm/lake-stream/values.yaml:58`, `95-100`

**Mechanism:**
1. **Unbounded S3 stalls:** `S3Client::new` uses `aws-sdk-s3` defaults where `operation_timeout`, `operation_attempt_timeout`, and `read_timeout` are unset (`None`), and `s3_flusher` awaits `uploader.exists` / `uploader.upload` with no timeout in steady state (`deadline_rx` is `None`). If 4 TCP streams to S3 stall mid-body behind a NAT/LB blackhole without sending `RST`, all `s3_flush_concurrency = 4` permits hang forever without entering the retry loop, blocking eviction across the node.
2. **Pod OOM sizing:** `values.yaml` sets `maxMemoryBytes = 6 GiB` inside an `8 GiB` container limit, but `ArenaBudget` excludes:
   - `ExtentIndex` `mmap` RSS: up to `+1.2 GiB` on 20-byte records (or up to `+6.0 GiB` on 4-byte records, since `index_capacity = capacity / 4 * 4B`),
   - `s3_flusher` encode buffers: `4 * 256 MiB = +1.0 GiB` (`s3_codec.rs:351`),
   - `S3ReadCache`: `+256 MiB`,
   - `DownstreamPool`: `+256–512 MiB`,
   - Tokio/jemalloc overhead — totaling **`> 8.7 GiB` RSS**, triggering Linux cgroup `SIGKILL` (`OOMKilled`).

**Required remediation:**
- Configure `aws_config::timeout::TimeoutConfig` (`connect_timeout`, `read_timeout`, `operation_attempt_timeout`) on `S3Client` (and/or bound per-attempt upload duration in `s3_flusher`).
- Lower default `extentNode.maxMemoryBytes` in `values.yaml` to `~4.5 GiB` for an `8 GiB` pod limit (or raise pod memory limit to `12 GiB`), and account for `ExtentIndex` worst-case density or document minimum record size assumptions.

**Acceptance criteria:**
- Unit test with a hung `S3Uploader` verifying `s3_flusher` times out a stalled attempt and retries; stress test verifying peak RSS stays below pod memory limit under concurrent 256 MiB flushes + cold reads.

---

### `CARBON-009` — P1: StatefulSet rolling restarts lack a replica/flush safety gate and can permanently lose acknowledged S3 data during `helm upgrade`

- **Status:** `[x]` Fixed
- **References:**
  - `deploy/helm/lake-stream/templates/en-statefulset.yaml:128-138`
  - `deploy/helm/lake-stream/values.yaml:62-66`, `101-103`
  - `components/extent-node/src/metrics.rs:566-581` (`/healthz`)

**Mechanism:**
`en-statefulset.yaml` uses `tcpSocket` on `rpc` (`initialDelaySeconds: 5, periodSeconds: 5`) with `pdb.maxUnavailable: 1`. During a routine 3-pod `RF = 2` rolling restart (`en-2 -> en-1 -> en-0`):
1. Terminating `en-2` wipes its volatile RAM and triggers DR `FlushExtent` on `en-1` (now the **sole surviving copy** of those extents).
2. `en-2` restarts and passes `tcpSocket` readiness in `5–10s` with empty RAM.
3. Kubernetes sees `3/3` Ready pods and immediately sends `SIGTERM` to `en-1` while `en-1` still holds multi-GiB unflushed S3 extents as the last surviving copy. Once `shutdownFlushTimeoutSecs` (`30s`) elapses, `s3_flusher` aborts remaining uploads (`in_flight.abort_all()`) and exits — permanently destroying acknowledged S3 data.

**Required remediation:**
- Add a cluster-safe `/readyz` endpoint (or `preStop` hook querying SM) that blocks pod readiness / next-pod disruption while any S3 stream has `Sealed` (unflushed) extents or under-replicated `Active` extents whose only live copy would be endangered.
- Size `shutdownFlushTimeoutSecs` and `terminationGracePeriodSeconds` conservatively for draining `maxMemoryBytes` at minimum expected S3 egress bandwidth.

**Acceptance criteria:**
- Rolling-restart test across all 3 ExtentNodes under continuous `RF = 2` S3 write load verifying `0` lost acknowledged records and `100%` of sealed extents reaching `Flushed`.

---

### `CARBON-010` — P1: Helm `en-statefulset.yaml` injects a static `availabilityZone` (defeating multi-AZ replica spreading), and plaintext unauthenticated TCP defaults to `networkPolicy.enabled: false`

- **Status:** `[x]` Fixed
- **References:**
  - `deploy/helm/lake-stream/templates/en-statefulset.yaml:103-110`
  - `deploy/helm/lake-stream/templates/configmap-en.yaml:13-15`
  - `deploy/helm/lake-stream/values.yaml:68-70`, `115-134`
  - `components/stream-manager/src/allocator.rs:97-143`

**Mechanism:**
1. **Broken multi-AZ placement in Kubernetes:** `en-statefulset.yaml` sets `AVAILABILITY_ZONE` from a single chart-wide `.Values.extentNode.availabilityZone` string (default `""`). All StatefulSet pods across `az-1`, `az-2`, `az-3` register with identical `availability_zone = ""`, so `Allocator::select_fault_domain_diverse` treats all pods as belonging to the same AZ and can place both Primary and Secondary of an `RF = 2` stream in the same AZ.
2. **Unauthenticated plaintext network surface:** RPC ports (`9800`, `9801`) and metrics (`9811`) have no authentication or TLS (`Disconnect`, `SealStreamManager`, `CreateStream`, `FlushExtent`, `Read` trust any caller), while `values.yaml` defaults `networkPolicy.enabled: false`.

**Required remediation:**
- Populate `AVAILABILITY_ZONE` dynamically per pod in the Helm initContainer/entrypoint (e.g., cloud IMDS zone endpoint, or reading the node's `topology.kubernetes.io/zone` label via a minimal ServiceAccount, with static override fallback).
- Enable `NetworkPolicy` by default for production values (or add shared bearer/HMAC cluster token authentication on control/data RPCs and optional `tokio-rustls`).

**Acceptance criteria:**
- `helm template` + multi-zone deployment check confirming each StatefulSet pod registers its own node zone in MySQL `node.availability_zone`, and unauthorized peers are blocked by `NetworkPolicy` or RPC auth.

---

## P2 — Protocol Fencing, Quarantine, Retention & Observability

### `CARBON-011` — P2: `Epoch(0)` wildcard in `handle_append` / `handle_append_batch_inner` bypasses `EpochStale` fencing for initial-epoch zombie writers

- **Status:** `[x]` Fixed
- **References:**
  - `components/extent-node/src/store/append.rs:70-79`, `1602-1615`
  - `components/stream-manager/src/store.rs:853`, `874`, `929` (`handle_create_stream`)

**Mechanism:**
`CreateStream` initializes every stream at `Epoch(0)`, while `handle_append` and `handle_append_batch_inner` skip epoch validation whenever `client_epoch == Epoch(0)` (`if client_epoch != Epoch(0) && client_epoch != epoch`). If a stream's `Epoch(0)` Primary is later re-selected as Primary in `Epoch(2)` (or `Epoch(1)` after a Secondary failover), delayed or zombie `Epoch(0)` client writes are accepted into the new epoch instead of returning `ErrorCode::EpochStale`.

**Required remediation:**
Start newly created streams at `Epoch(1)` in `CreateStream` (reserving `Epoch(0)` strictly for explicit unversioned test/internal calls, or require exact `client_epoch == epoch` for all client appends).

**Acceptance criteria:**
- Unit/integration test: create stream (`Epoch(1)`), seal twice so the original Primary becomes Primary again at `Epoch(3)`, send an `Append` with the initial epoch, and verify `ErrorCode::EpochStale` is returned.

---

### `CARBON-012` — P2: Post-eviction `ForwardChecksum` falsely quarantines healthy Secondaries, and `ForwardChecksum` is dispatched out-of-order after successor writes

- **Status:** `[x]` Fixed
- **References:**
  - `components/extent-node/src/store/forward.rs:762-805` (`handle_forward_checksum`)
  - `components/extent-node/src/store/append.rs:218-340`, `834-839`, `1106-1114`, `1908-2024`
  - `docs/design.md:47`

**Mechanism:**
1. On `ExtentFull`, `append.rs` retries writes on `E2` and drains follower batches (potentially rolling `E2 -> E3 -> ...`) *before* calling `dispatch_seal_outcome` (`send_forward_checksum(E1)`), contrary to `docs/design.md:47`.
2. In `handle_forward_checksum` (`forward.rs:762-768`):
   ```rust
   if !stream
       .with_extent(extent_id, |extent| extent.epoch == epoch)
       .unwrap_or(false)
   {
       self.quarantine_forwarding(stream_id, epoch);
       return;
   }
   ```
   If `E1` was already legitimately evicted on the Secondary (via fast `SM -> EN` `ForwardFlushed(E1)` or `Memory` `cache_extents` eviction) before `ForwardChecksum(E1)` arrived on `P -> S`, `with_extent(E1)` returns `None`, `.unwrap_or(false)` evaluates to `false` (making lines `800-805` unreachable dead code), and the healthy Secondary is **falsely quarantined for the rest of the epoch**.

**Required remediation:**
- In `handle_forward_checksum`, quarantine only when `with_extent(extent_id, ...)` returns `Some(false)` (epoch mismatch); when `None` (extent already evicted), log debug/warn and return without quarantining.
- Emit `send_forward_checksum` immediately inside `seal_and_create` (before successor `ForwardInitExtent` / `ForwardBatch` frames) to preserve strict FIFO wire order.

**Acceptance criteria:**
- Unit test delivering `ForwardChecksum` for an already-evicted extent on a Secondary and verifying `forwarding_quarantined` remains `false` and subsequent `Forward` frames on the active extent succeed.

---

### `CARBON-013` — P2: Same-`addr` multi-`node_id` races in `update_heartbeat` and `is_node_alive_by_addr`, plus deferred Phase 2 commit in `reallocate_unready_epoch`

- **Status:** `[x]` Fixed
- **References:**
  - `components/stream-manager/src/metadata.rs:1076-1090`, `1377-1386`, `1415-1424`, `1568-1579`
  - `components/stream-manager/src/store.rs:1855-1923` (`reallocate_unready_epoch`)

**Mechanism:**
1. `register_node_with_incarnation` marks older `node_id`s sharing `addr` as `Dead`, but `update_heartbeat` (`UPDATE node SET last_heartbeat = NOW(3), state = Alive WHERE node_id = ?`) can revive a superseded `node_id` on a late in-flight heartbeat — leaving **two `Alive` rows with the same `addr`** and duplicating `LEFT JOIN node` rows in `get_replicas_with_liveness` / `describe_stream_extents`.
2. Conversely, `is_node_alive_by_addr` runs `SELECT state FROM node WHERE addr = ?` (`fetch_optional` without `AND state = 1`), which can match an older `Dead` row on the same `addr` and falsely report a live node as dead.
3. `reallocate_unready_epoch` bumps the epoch when one replica of an unready epoch died, leaving surviving replicas that already processed `RegisterExtent(expected_epoch)` with an unsealed empty extent until the next `repair_pending_seal_commits` tick.

**Required remediation:**
- In `update_heartbeat`, guard `AND NOT EXISTS (SELECT 1 FROM (SELECT 1 FROM node n2 WHERE n2.addr = node.addr AND n2.node_id != node.node_id AND n2.state = 1) AS x)` (or only update `WHERE node_id = ? AND state = 1`, requiring reconnect after `Dead`).
- Change `is_node_alive_by_addr` to `SELECT 1 FROM node WHERE addr = ? AND state = ? LIMIT 1`.
- Call `spawn_seal_phase2_commits` inside `reallocate_unready_epoch` immediately after `bump_epoch_and_seal_allocate` succeeds.

**Acceptance criteria:**
- Metadata integration test registering `node-a` then `node-b` on the same `addr`, sending a late `update_heartbeat("node-a")`, and verifying `is_node_alive_by_addr` is `true` and `get_replicas_with_liveness` returns exactly 1 row for `addr`.

---

### `CARBON-014` — P2: `StreamClient` leaks `PendingWaiter::Coalesced` entries on dropped batch ACK + timeout, and `SM::handle_query_offset` returns `Offset(0)` for unknown streams

- **Status:** `[x]` Fixed
- **References:**
  - `components/client/src/lib.rs:199-235`, `380-386` (`StreamClient::writer_task`, `send_request`)
  - `components/stream-manager/src/store.rs:1250-1282` (`StreamManagerStore::handle_query_offset`)

**Mechanism:**
1. When `StreamClient::writer_task` auto-coalesces `>= 2` `Append` frames, it removes each caller's `orig_id` from `inner.pending` and inserts `PendingWaiter::Coalesced(waiters)` under a synthetic `batch_req_id`. If the server drops the response (`response_tx` full) and callers time out after `request_timeout`, each caller executes `pending.remove(&orig_id)` (a no-op), leaking `batch_req_id` in `inner.pending` for the lifetime of the connection.
2. `StreamManagerStore::handle_query_offset` checks `if extents.is_empty() { return Ok(Offset(0)); }` without checking whether `stream_id` exists in `stream`, returning `Offset(0)` instead of `ErrorCode::UnknownStream` (inconsistent with `ExtentNodeStore::handle_query_offset`).

**Required remediation:**
- Track coalesced batch creation timestamps (or sweep dead/closed `oneshot::Sender` waiters periodically in `writer_task`) so timed-out `batch_req_id` entries are evicted from `inner.pending`.
- Verify `self.store.get_stream(stream_id).await?.is_some()` in `StreamManagerStore::handle_query_offset` and return `ErrorCode::UnknownStream` when absent.

**Acceptance criteria:**
- Unit tests verifying `StreamClient` `inner.pending.len()` returns to `0` after coalesced request timeouts, and `SM::QueryOffset` on a non-existent `StreamId` returns `StorageError::UnknownStream`.

---

### `CARBON-015` — P2: Unbounded MySQL `extent` / `stream_replica` growth vs S3 lifecycle TTL, unscoped `describe_stream_extents` replica scan, missing SM metrics, and `docs/frame-format.md` drift

- **Status:** `[x]` Fixed
- **References:**
  - `components/stream-manager/src/metadata.rs:1115-1195` (`describe_stream_extents`)
  - `components/stream-manager/migrations/V1__initial_schema.sql:16-47`
  - `src/bin/stream-manager.rs:1-66`
  - `docs/frame-format.md:49-50`, `305`, `618`, `775`

**Mechanism:**
1. **Metadata retention vs S3 TTL:** `docs/design.md:19` delegates cold object expiration to S3 bucket lifecycle policies, but MySQL `extent` and `stream_replica` rows are never pruned (`~1.44M` `extent` rows/day at `1,000` S3 streams with `60s` `flush_interval_secs`). Once S3 deletes expired `.dat` objects, `Seek` and `DescribeStream` still return `Flushed` rows pointing to deleted `s3_key`s (`NoSuchKey` `InternalError` instead of `InvalidOffset`), and `describe_stream_extents(stream_id, count = 1)` (`metadata.rs:1143`) still fetches **all historical epochs** from `stream_replica` for `stream_id`.
2. **StreamManager observability:** Unlike `ExtentNode` (`metrics.rs`), `StreamManager` exposes no Prometheus `/metrics` or `/healthz` endpoint (no visibility into leadership state, failover counts, Phase 1/2 seal latencies, or MySQL query errors).
3. **Documentation drift in `docs/frame-format.md`:**
   - Lines `49-50`: still states `FORWARD` and `UPDATE_EXTENT` have no responses / are fire-and-forget (contradicting `ForwardFlushedAck = 0x04` and `UpdateExtentAck = 0x01`).
   - Line `305`: states `SEAL_EXTENT_NODE` Phase 2 is fire-and-forget (contradicting `SealExtentNodeCommitResp = 0x03`).
   - Line `618`: states `WATERMARK` quorum is computed independently per `extent_id` (contradicting monotonic within-epoch watermarks in `ack_queue.rs:351-368` and `docs/design.md:658`).
   - Line `775`: documents unimplemented opcode `0x20 STREAM_MANAGER_MEMBERSHIP_CHANGE`.

**Required remediation:**
- Add configurable metadata retention / trim GC (deleting `Flushed` `extent` rows older than S3 retention TTL and orphaned `stream_replica` epochs, advancing a stream `trim_offset` floor so `Seek` returns `InvalidOffset` cleanly), and filter `describe_stream_extents` replica lookup to only the epochs present in `extent_rows`.
- Add Prometheus `/metrics` + `/healthz` + OTLP metrics to `StreamManager`.
- Sync `docs/frame-format.md` (and `docs/design.md:36, 47`) with the v3 FlatBuffers protocol and current lifecycle semantics.

**Acceptance criteria:**
- Integration test verifying metadata retention GC prunes expired `Flushed` extents and `Seek` below the trim floor returns `InvalidOffset`; `SM` `/metrics` & `/healthz` scrape test; doc review pass with zero contradictions against `protocol.fbs`.

---

### `CARBON-016` — P2: Unrecoverable `Sealed` extent after loss of all full copies re-uploads partial S3 objects every `3s` forever with no terminal state or alert (`OPUS-003`)

- **Status:** `[x]` Fixed
- **References:**
  - `components/stream-manager/src/store.rs:2611-2636` (`resolve_secondary_seal_quorum`)
  - `components/stream-manager/src/store.rs:2482-2590` (`flush_stale_extents`, `send_flush_extent_to_all_replicas`)
  - `components/stream-manager/src/metadata.rs:1583-1600` (`get_stale_sealed_extents`)
  - `components/extent-node/src/s3_flusher.rs:407-436`, `572-613` (`s3_flusher::flush`)

**Mechanism:**
Under `RF >= 2` (e.g., `RF = 3`), fallback seal sets `end_offset` to the maximum offset across responding Secondaries (say `S1` at `100`, while `S2` lagged/quarantined at `60`). If `S1` also crashes before uploading `[0, 100)` to S3 (double failure of `Primary` + `S1` before S3 flush), no surviving replica holds the canonical `[0, 100)` range:
1. Once `sealed_at` passes `flush_staleness_threshold_ms` (`5m`), `flush_stale_extents` runs on **every `heartbeat_check_interval_ms` tick (`3s`)** forever, querying `get_replicas` (including dead `Primary` and dead `S1`, triggering repeated `500ms` connect timeouts).
2. On surviving partial `S2` (`[0, 60)`), `s3_flusher::flush` uploads partial key `{ns}/data/{sid}/0_60.dat`, sees `is_canonical == false` (`60 < 100`), leaves `!ext.is_flushed()`, and clears `flush_in_progress`.
3. On the next `3s` tick, SM sends a fresh `FlushExtent(0, 100)` to `S2`. Because `s3_flusher.rs:407` only runs `uploader.exists(&key)` when `attempt > 1` and `S2` records no "partial upload already completed" flag, **`S2` re-snapshots, re-encodes, and re-PUTs up to `256 MiB` to `{ns}/data/{sid}/0_60.dat` every `3s` indefinitely**, permanently pinning `E1` in `S2`'s RAM (`!is_flushed()`) with no terminal metadata state, operator alert, or metric.

**Required remediation:**
- On ExtentNode, record when an extent's partial DR upload (`actual_end_offset < req.end_offset`) has already succeeded at `actual_end_offset` (or check `uploader.exists(&key)` before uploading partial keys) so repeated `FlushExtent` RPCs do not re-encode and re-PUT the same partial S3 object every `3s`.
- In `flush_stale_extents`, send `FlushExtent` only to `is_alive` replicas (`get_replicas_with_liveness`), apply exponential backoff or a bounded retry/escalation policy on unflushable `Sealed` extents when no live replica can satisfy `end_offset`, and emit an explicit counter metric + error log (and/or terminal `DataLost` / `PartialFlushed` metadata marker) so operators can intervene and replicas can reclaim pinned RAM.

**Acceptance criteria:**
- Integration test (`RF = 3`, `StorageClass::S3`): replicate `100` records to `S1` and `60` records to `S2`, kill `Primary`, seal (resolving `100`), kill `S1` before S3 upload, advance past `flush_staleness_threshold_ms`, and verify `S2` uploads `0_60.dat` at most once (no repeated `3s` S3 PUT storm) and SM surfaces the unrecoverable extent metric/state cleanly.

---

## Recommended Fix Order

1. **`CARBON-001` (P0)** + **`CARBON-006` (P1)** — Disjoint fallback-seal extent ranges + Primary-only quorum-offset batched progress reporting.
2. **`CARBON-002` (P0)** — Incomplete/quarantined Secondary read rejection + `ClusterClient` replica fallback on empty `Sealed`/`Flushed` reads.
3. **`CARBON-003` (P1)** — Per-epoch evicted extent tracking so idle S3 streams survive Primary failover after TTL eviction.
4. **`CARBON-004` (P1)** + **`CARBON-005` (P1)** — Immediate `Disconnect` on `ExtentNode::stop`, `RF = 1` S3 shutdown seal, and `RF >= 1` DR flush retry hardening.
5. **`CARBON-007` (P1)** + **`CARBON-008` (P1)** — Percent-encoded `mysql_url()` + MySQL/S3 client timeouts + pod memory budget alignment.
6. **`CARBON-009` (P1)** + **`CARBON-010` (P1)** — Flush-safe StatefulSet readiness/rolling-update gate, dynamic per-pod AZ discovery, and `NetworkPolicy` / RPC auth.
7. **`CARBON-011` .. `CARBON-016` (P2)** — `Epoch(1)` initial stream epoch, post-eviction `ForwardChecksum` fix, same-`addr` heartbeat SQL guards, client pending cleanup, metadata retention GC, SM metrics, `docs/frame-format.md` sync, and unrecoverable `Sealed` extent dedup/escalation.
