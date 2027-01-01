# Cross-Protocol Performance Optimization Plan (KV, MQTT, SQS, PartitionServer)

**Target Branch:** `develop` (post-`4a74d618`: Foyer hybrid SSD + `opt-5` SlateDB/PS fixes)
**Scope:** Eliminate the remaining measured bottlenecks across `partition-server`, `protocol-sqs`, `broker-kv`, and `protocol-mqtt` identified on the 6-server (`en1..en6.cloud`) × 4-client (`c1..c4.cloud`) cloud cluster (`S3` and `JournalS3`, RF=3, Tencent COS + `/data` NVMe Foyer hybrid cache).

---

## 1. Current Measured Baseline & Bottleneck Summary (`4a74d618`)

| Layer / Workload | Current `S3` | Current `JournalS3` | Primary Bottleneck |
| --- | ---: | ---: | --- |
| **SQS `S2-bal`** (`192q, 240w, 10e`, 33/67) | `44,854.7 msg/s` | `32,241.5 msg/s` | `ReceiveMessage` holds `coord.commit_lock` across ExtentNode `read_payloads` + 83% cross-broker PS RPCs + 1-inflight PS group commit |
| **SQS `S3`** (`192q, 320w, 10e`, `send-only`) | `98.7k–120.0k msg/s` | `98,175.7 msg/s` | Single-inflight `run_group_commit_loop` (`2.89` writes/wave on `S3`, `5.15` on `JournalS3`) × 12 queue ranges |
| **SQS `S1`** (`192q, 192w, 1e`, 50/50) | `10,080.6 msg/s` | `6,557.3 msg/s` | 3 durable PS writes + 10–12 internal RPCs per single-message lifecycle, 83% remote |
| **SQS `S4`** (`96q, 72w, 10e, 64 KiB`) | `10,018.4 msg/s` (`626.2 MiB/s`) | — | Client NIC / TLS bandwidth ceiling (`~10 Gbps` combined ingress+egress across 4 × 1.5 Gbps NICs) |
| **KV `64w` (`6r`, 1 KiB)** | `37.2k` put / `52.3k` 80/20 R/W | `15.0k` put / `33.9k` 80/20 R/W | Single-inflight per-range group commit + `POOL_LANES = 4` + 6-range count |
| **MQTT `B3d` QoS 2 (`32w`, 6 brokers)** | `6,475.6 ops/s` | `2,705.1 ops/s` | 2 client RTTs + 2 separate durable KV writes (`I` marker put on `PUB`, delete on `PUBREL`) |
| **MQTT `B1` Will Burst (`288` on 1 host)** | `207/288` (`81` err) | `240/288` (`48` err) | Single-host burst contention / connect limit on `c1` |

---

## 2. End-to-End Data Flow Changes

### 2.1 SQS `ReceiveMessage` & Owner-Broker Affinity Data Flow

#### Current Data Flow (Stateless Round-Robin + Payload Read Inside `commit_lock`)

```mermaid
flowchart LR
    Client["SQS Client (TLS + SigV4)"] --> B_recv["Receiving Broker A (5/6 non-owner)"]
    B_recv --> LockA["Acquire QueueCoordinator.commit_lock (Broker A)"]
    LockA --> Rpc1["TCP+HMAC GET [Q,H,F] -> Broker B (PS Owner)"]
    Rpc1 --> Rpc2["TCP+HMAC SCAN T + SCAN R -> Broker B"]
    Rpc2 --> Rpc3["TCP+HMAC multi_get M_0..M_9 -> Broker B"]
    Rpc3 --> EnRead["TCP read_batch -> ExtentNode (HELD INSIDE LOCK)"]
    EnRead --> Rpc4["TCP+HMAC write_batch -> Broker B (1-inflight WAL)"]
    Rpc4 --> UnlockA["Release commit_lock -> Render HTTP"]
```

- **83.3% (5/6)** of all PS RPCs cross TCP + FlatBuffers + HMAC-SHA256.
- `QueueCoordinator` on Broker A only sees 1/6 of a queue's traffic (diluting `pending_sends` / `pending_deletes` coalescing 6× and causing cross-broker `H` CAS invalidations).
- ExtentNode `read_payloads` holds `coord.commit_lock` open across a full network RPC (1–10 ms).

#### Target Data Flow (Owner-Broker Forwarding + Lock-Split `ReceiveMessage`)

```mermaid
flowchart LR
    Client["SQS Client (TLS + SigV4)"] --> B_recv["Receiving Broker A (TLS + SigV4 AuthN/AuthZ)"]
    B_recv -->|"1/6 local owner"| Owner["Broker B (PS Range Owner, sqs_enabled=true)"]
    B_recv -->|"5/6 single-hop HMAC-authenticated peer RPC"| Owner
    Owner --> LockB["Acquire QueueCoordinator.commit_lock (100% queue traffic)"]
    LockB --> Local1["In-process PS GET [Q,H,F] + SCAN T/R + multi_get M (0 TCP/HMAC)"]
    Local1 --> Local2["In-process PS write_batch (Pipelined Group Commit)"]
    Local2 --> UnlockB["Release commit_lock immediately"]
    UnlockB --> EnRead["EN read_payloads (OUTSIDE LOCK) -> deadline check -> render"]
    EnRead -->|"Peer reply or direct HTTP"| Client
```

- **100%** of PS reads, scans, and writes on queue-scoped SQS actions run **in-process** on the range-owner broker (zero TCP/HMAC/FlatBuffers).
- **100%** of a queue's sends/deletes coalesce on a single `QueueCoordinator` (up to 6× larger waves, near-zero cross-broker `H` CAS conflicts, near-100% `commit_epoch` cache hit rate).
- `coord.commit_lock` is released **before** ExtentNode `read_payloads`, cutting lock hold time by 25–40%.
- **Long-polling (`WaitTimeSeconds > 0`) exception:** Parked waits are **never** held on an open peer RPC stream. Only immediate claim attempts (`poll_claim`) forward to the owner; if empty, the receiving broker parks locally (or wakes on queue-ready hint) so peer sockets are never exhausted by 20-second long polls.

### 2.2 PartitionServer Pipelined Group-Commit Data Flow

#### Current Data Flow (Single-Inflight Leader)

```mermaid
flowchart LR
    Rx["WriteRequest mpsc"] --> Leader["Leader: prefetch + CAS + db.write (Wave N)"]
    Leader --> Wait["Leader BLOCKED on handle.await_durable() (0.75-3.6 ms)"]
    Wait --> Reply["Drop gap_guard + advance durable_revision + reply Wave N"]
    Reply -->|"Only now start Wave N+1"| Leader
```

#### Target Data Flow (Pipelined Leader + Bounded FIFO Durability Reaper)

```mermaid
flowchart LR
    Rx["WriteRequest mpsc"] --> Leader["Wave Leader: prefetch(Memory) + CAS + begin_write + db.write"]
    Leader -->|"Bounded FIFO channel (cap = max_in_flight, 1..=5)"| Reaper["FIFO Durability Reaper"]
    Leader -->|"Immediately start Wave N+1"| Leader
    Reaper --> Await["await_durable() in strict submission order N, N+1, ..."]
    Await -->|"On Ok"| Commit["Drop gap_guard + advance durable_revision + reply Wave N"]
    Await -->|"On Err"| FailClosed["Set closed=true + fail Wave N AND all queued N+1.."]
```

- **Read/Write Isolation Invariant:**
  - External readers (`get_durable_at`, `multi_get_at`, `scan_at`) continue reading with `DurabilityLevel::Remote` (`last_flushed_seq`), so uncommitted pipelined MemTable entries from Wave `N+1` are **never visible to external reads** before WAL durability.
  - `run_group_commit_loop` (the sole writer) reads with `DurabilityLevel::Memory`, so Wave `N+1`'s CAS deterministically sees Wave `N`'s MemTable mutations.
  - `DeadGapIndex::begin_write(&put_keys)` guards move into `PendingDurableWave` and are dropped by the FIFO reaper **only after `await_durable()` succeeds**, preventing any concurrent scan from caching a dead gap over an in-flight `Put`.

---

## 3. Workstream 1 — Move `read_payloads` Outside `coord.commit_lock` in SQS `ReceiveMessage`

**Target file:** `components/protocol-sqs/src/queue/delivery/claim.rs` (`poll_claim_with_prefetch`, lines 190–488)

### Changes
1. Keep `server::reserve_response(budget)?` (computed from `Message` metadata via `m.charge(budget, xml)`) **before** `d.finish(self)` so oversized responses still reject cleanly without mutating leases.
2. Inside the `commit_lock` + `retry` scope:
   - Mutate each selected `Message` (`nonce`, `count`, `local_count`, `start`, `first`, `state`), issue receipt handles, record FIFO `Attempt` leases, commit `d.finish(self).await?`, call `coord.note_commit()`, and advance `coord.floors`.
   - Return `ClaimedBatch { messages: Vec<(Message, String)>, deadline: u64, visibility: u64 }` and **drop `_lock` immediately**.
3. Outside `commit_lock`:
   - Call `self.read_payloads(q, &claimed.messages).await?` via `PayloadLog::read_batch`.
   - Check `if visibility > 0 && self.now()? >= deadline { return Err(Error::ServiceUnavailable); }`.
   - Render `out.push(m.render(input, &data, handle))` and return `Ok(Some(out))`.

### Semantics & Edge Cases
- **Immutable payloads:** ExtentNode payloads are immutable by `(stream, offset)`.
- **Post-commit EN read failure:** If `read_payloads` fails transiently after `d.finish()`, the message's `receive_count` has already incremented by 1 and the lease stays active until `VisibilityTimeout` expires (or immediately `Ready` when `visibility == 0`). This matches standard SQS at-least-once semantics (identical to a client disconnect immediately after commit).
- **DLQ `maxReceiveCount = 1` edge case:** On queues with a DLQ configured at `maxReceiveCount == 1`, a transient ExtentNode read failure after `d.finish()` causes the next receive to redrive to DLQ one attempt earlier than pre-commit read. Keep pre-commit read when `guard.value.spec.policies.route.as_ref().is_some_and(|r| r.max_receive_count <= 1)` if strict preservation for `maxReceiveCount == 1` is desired; otherwise standard at-least-once behavior applies.
- **FIFO `ReceiveRequestAttemptId` replay:** Because `Attempt` is already durably committed inside `d.finish()`, a client retry with the same `ReceiveRequestAttemptId` hits the replay path and re-reads payloads without incrementing `count` again.

---

## 4. Workstream 2 — Pipelined Group Commit in `PartitionStore` (`max_in_flight > 1`)

**Target files:** `components/partition-server/src/{store.rs,storage.rs,host.rs}`, `components/broker-core/src/partition.rs`, `conf/lake-broker.toml`

### Changes
1. **Split `run_group_commit_loop` into Wave Leader + FIFO Durability Reaper** connected by `mpsc::channel<PendingDurableWave>(max_in_flight)` (`max_in_flight` from `RangeConfig::max_in_flight`, validated `1..=5`):
   - **Wave Leader:** prefetches wave keys in parallel, evaluates CAS, allocates monotonic `highest_rev`, acquires `gap_guard` and `InFlightWriteGuard`, calls `db.write(merged_batch).await`, and sends `PendingDurableWave` to the reaper channel.
   - **FIFO Durability Reaper:** awaits `wave.handle.await_durable().await` strictly in submission order, drops `gap_guard` after durability, updates `current_revision` / `durable_revision` / `durable_tx` / metrics, verifies `grant`, and wakes waiters.
   - **Fail-closed ordering:** on any `await_durable()` error at wave `k`, sets `closed = true`, wakes `durable_tx`, fails wave `k`, and drains/fails all subsequent queued waves `k+1..` so no later wave can ever observe `Ok` after an earlier WAL error.
2. **Shutdown & Flush Safety (`PartitionStore::close`):**
   - Each queued `PendingDurableWave` holds an `InFlightWriteGuard`, so `PartitionStore::close()`'s existing `while self.in_flight_writes.load(Ordering::Acquire) > 0` drain automatically waits for every pipelined wave to complete before `self.db.close()`.
3. **Config & Tuning:**
   - Keep `DEFAULT_PARTITION_MAX_IN_FLIGHT = 1` as default until cloud soak validates `2`/`4` across failover/fencing; document `partition.max_in_flight = 2..4` in `conf/lake-broker.toml` for high-throughput workloads.

### Unit Tests (`components/partition-server/src/tests.rs`)
- FIFO reply ordering under concurrent pipelined writes (`max_in_flight = 4`).
- `DeadGapIndex` guard held until after `await_durable()` so concurrent scans never skip in-flight `Put` keys.
- Fail-closed propagation: simulated WAL error on wave `k` fails waves `k..N` and closes the store.

---

## 5. Workstream 3 — SQS Owner-Broker Queue Affinity

**Target files:** `components/broker-kv/src/router.rs`, `components/broker-core/src/{cluster/,mesh.rs,lib.rs}`, `components/protocol-sqs/src/{server/,queue/}`

### Changes
1. **Expose range-owner lookup on `PartitionClient`** (`components/broker-kv/src/router.rs`):
   - Add `pub fn route_owner(&self, table: TableId, key: &PartitionKey) -> Option<(u64, String, bool)>` returning `(ps_server_id, ps_endpoint, is_local)` from the cached `PartitionMap` (`RwLock` read, zero network I/O).
2. **Peer Broker Mapping & Capability Advertisement (`broker-core/src/cluster/`):**
   - Extend `BrokerNode` metadata (or peer handshake) with `ps_endpoint` (matching `PartitionMap::servers[id].endpoint`, e.g., `172.17.0.9:17921`) and capability flags (`sqs_enabled: bool`, `sqs_affinity_v1: bool`) — avoiding fragile IP-only matching on multi-broker-per-host setups (`127.0.0.1` tests) and skipping non-SQS PS-only pods cleanly!
3. **HMAC-Authenticated Single-Hop Forwarding over `BrokerMesh`** (`components/broker-core/src/mesh.rs` + `protocol-sqs`):
   - Add a dedicated request/response framing tag (`TAG_SQS_FORWARD_REQ` / `TAG_SQS_FORWARD_RESP`) on `BrokerMesh` using a **dedicated connection lane** (isolated from MQTT `DirectPublish` / control traffic) and **HMAC-SHA256 authentication keyed by `LAKE_PS_RPC_KEY`** over `(request_id, account, action, queue_url, timestamp_ms, body)`.
   - Scope forwarded actions strictly to non-blocking queue-scoped data-plane actions: `SendMessage`, `SendMessageBatch`, `ReceiveMessage` (immediate claim attempt only; long-poll waits remain local), `DeleteMessage`, `DeleteMessageBatch`, `ChangeMessageVisibility`, `ChangeMessageVisibilityBatch`.
   - Include a single-hop guard (`forwarded: bool`) so a forwarded request can never bounce twice during range migration.
   - **Automatic local fallback:** If the range owner has `sqs_enabled == false`, lacks `sqs_affinity_v1` (during rolling upgrade), is unreachable, or returns a stale-owner hint, the receiving broker executes the request locally via `PartitionClient` transparently.

---

## 6. Workstream 4 — Client Pool, Range Density, & MQTT B1 / QoS 2 Polish

**Target files:** `components/broker-kv/src/router.rs`, `components/protocol-mqtt/src/`, PM/cloud configs

1. **Widen `POOL_LANES`** (`components/broker-kv/src/router.rs:23`): raise from `4` to `8` (or make configurable) to relieve TCP writer contention at `64w–360w` concurrency.
2. **Higher Range Density Benchmark:** benchmark `24` and `36` SQS queue ranges (4–6 ranges per 8-vCPU host) alongside `12` ranges on fresh tables.
3. **MQTT `B1` Will Burst & QoS 2:** diagnose the single-host `c1` 288-client Will `CONNECT` errors (`err = 48–81`, checking `0x88` vs TCP listen backlog / CAS retries) and fix any unintended rejection; re-measure MQTT QoS 2 (`B3c`/`B3d`) once Workstream 2 (`max_in_flight > 1`) lands.

---

## 7. Deployment Constraints, Security Boundaries & Capacity Sizing

### 7.1 Network, Firewall, & Security Boundaries

| Surface | Constraint & Impact | Mitigation |
| --- | --- | --- |
| **Ports & Firewalls** | Workstreams 1, 2, and 4 require **zero new ports**. Workstream 3 multiplexes SQS forwarding over existing `mesh_port` (`9093`), requiring **zero new Kubernetes NetworkPolicy / firewall rules** beyond the existing broker-to-broker `mesh_port` allowance. | Verify `mesh_port` is strictly private (never exposed on a public VIP/NLB) per `deploy/helm/lake-stream/SQS.md`. |
| **Plaintext `BrokerMesh` Security** | `BrokerMesh` is plaintext TCP today. Forwarding *post-SigV4-authenticated* SQS requests without authentication would let any pod reaching `mesh_port` forge requests for any SQS account. | Mandate **HMAC-SHA256 authentication (`LAKE_PS_RPC_KEY`) + timestamp replay window** on every `TAG_SQS_FORWARD_*` frame (matching `partition.port`'s existing trust model). Optional TLS on `BrokerMesh` remains a future cluster-wide hardening item. |
| **Zero-Listener / Heterogeneous Pods** | `lake-broker` allows running PS-only or Kafka/MQTT-only pods (`sqs_listen = None`, `deploy/helm/lake-stream/SQS.md:14`). A PS range owner might not host an SQS runtime. | Advertise `sqs_enabled` + `sqs_affinity_v1` in peer metadata; skip forwarding and fall back to local execution when the range owner is not an SQS-capable broker. |
| **Client TLS / DNS / SDK** | Clients continue connecting to any broker behind an L4 NLB / Service VIP with zero SDK, SigV4, or TLS certificate changes. | TLS terminates at receiving Broker A; `origin` URLs and SigV4 host headers remain unchanged. |

### 7.2 Rolling Upgrades & Backwards Compatibility

| Workstream | Wire / Storage Format Change? | Rolling Upgrade Safety | Rollback Safety |
| --- | --- | --- | --- |
| **W1 (`claim.rs` lock split)** | None | 100% safe (intra-broker) | Instant rollback |
| **W2 (Pipelined PS group commit)** | None (uses existing `LakeWal` `max_in_flight = 1..=5` & SlateDB WAL frames) | 100% safe (intra-PS); set `partition.max_in_flight = 1` to disable instantly | Instant rollback |
| **W3 (SQS owner affinity)** | New `BrokerMesh` tag + `broker_node` column/capability | Safe when gated by `sqs_affinity_v1` capability + automatic local fallback; requires `broker_node` schema update in `components/broker-core/src/cluster/store.rs` (in-place SQL edit per workspace rules, fresh cluster/schema sync) | Toggle off via config (`sqs.enable_owner_affinity = false`) or roll back cleanly |
| **W4 (`POOL_LANES = 8`, range count)** | `POOL_LANES`: none. Range count: **PM `[[tables.ranges]]` is immutable once committed** (`components/partition-manager/README.md:101`). | `POOL_LANES`: 100% safe. Higher range counts (`24`/`36`) apply **only to newly provisioned tables** until dynamic range splitting is implemented. | N/A |

### 7.3 Memory, Disk, FD & Admission Capacity Constraints

1. **Pod Memory Budget (`resources.limits.memory`) with `max_in_flight = K` + Higher Range Count (`R` ranges/host):**
   - **Shared Foyer Cache (fixed per host, independent of `R`):** `block_cache_bytes` (`512 MiB`) + `meta_cache_bytes` (`128 MiB`) = `640 MiB` RAM + `4 GiB` `/data` NVMe SSD.
   - **Per-Range Pipelined Write Memory (`scales with R × K`):** up to `K × 3.5 MiB` in-flight WAL frames per range (`K = 4, R = 6` -> `~84 MiB` worst case, negligible on 32 GiB hosts; bounded by `GROUP_COMMIT_MAX_WAL_BYTES`).
   - **Per-Range SlateDB Memtables (`scales with R`):** at `R = 6` active ranges/host (`36` SQS ranges across 6 hosts), lower `partition.slatedb.max_unflushed_bytes` from `1 GiB` to **`256–512 MiB`** and `max_concurrent_compactions` from `8` to **`2–4`** per range so peak memtable RAM stays `<= 1.5–3 GiB` and CPU compaction threads stay bounded on 8-vCPU hosts.
2. **SQS Admission Skew under Owner-Broker Affinity (Workstream 3):**
   - Today, a hot queue's traffic is spread across all `N` brokers (`1/N` of `max_active_requests` per broker).
   - With owner-broker affinity, **100% of a hot queue's storage requests land on its single owner broker**.
   - **Deployment rule:**
     - Receiving Broker A reserves `max_outbound_bytes` (for HTTP response buffering) and enforces client connection limits (`MAX_CONNECTIONS`).
     - Owner Broker B enforces storage admission (`max_active_requests`) on execution — so deployments enabling owner affinity on skewed hot-queue workloads must size `sqs.max_active_requests` for single-owner peak concurrency (e.g., `512–1024` instead of default `128`).
   - **Double-accounting guard:** Broker A must **not** hold a local storage `max_active_requests` permit while awaiting a forwarded call to Broker B (otherwise cluster-wide effective concurrency halves and deadlock/starvation risk rises if two brokers cross-forward under saturation).
3. **File Descriptors & Sockets:**
   - `POOL_LANES = 8`: `(N - 1) × 8` persistent PS TCP sockets per broker (`40` on 6 hosts, `152` on 20 hosts).
   - Workstream 3 dedicated SQS mesh lane: `(N - 1) × 2` persistent TCP sockets per broker (`10` on 6 hosts).
   - Total added FDs (`+50` per broker) is `< 0.03%` of the standard `ulimit -n 200000`.
4. **Failover & Fencing Safety (`max_in_flight > 1`):**
   - Under `LakeWal` (`components/slatedb-wal/src/lib.rs:71`), pipelined appends (`max_in_flight = 2..=4`) can observe out-of-order retries on ExtentNode primary failover (`InvalidProducerEpoch` / `SequenceOutOfOrder`). `LakeWal` retries sequence rejections once in order and closes the WAL on persistent error; `PartitionStore`'s FIFO durability reaper then fails closed for all queued waves, triggering clean PM failover without split-brain or lost ACKs.

---

## 8. Execution Order & Verification Plan

| Phase | Workstream | Verification |
| --- | --- | --- |
| **Phase 1** | Workstream 1 (`claim.rs` lock split) + Workstream 4 (`POOL_LANES = 8`, MQTT `B1` diagnosis) | `cargo clippy --locked`, `cargo test --locked -p protocol-sqs -p broker-kv -p protocol-mqtt`, `bash tests/sqs/sdk/run-isolated.sh` |
| **Phase 2** | Workstream 2 (`PartitionStore` pipelined group commit + FIFO durability reaper) | New `partition-server` ordering / `DeadGapIndex` / fail-closed unit tests, `cargo test --locked -p partition-server -p slatedb-wal`, `bash tests/sqs/sdk/run-isolated.sh`, `./scripts/miri.sh` |
| **Phase 3** | Workstream 3 (SQS owner-broker affinity over HMAC-authenticated `BrokerMesh` lane + capability check + local fallback) | Multi-broker SQS affinity, non-SQS owner fallback, and range-migration failover tests (`tests/sqs/`), `bash tests/sqs/sdk/run-isolated.sh` |
| **Phase 4** | Cloud 6-server × 4-client re-benchmark (KV + MQTT + SQS on `S3` & `JournalS3` with Foyer NVMe cache, sweeping `max_in_flight = 1, 2, 4` and `12` vs `24` SQS ranges) | Update `docs/testing/profiling-{kv,mqtt,sqs}.md`, verify all modified `.rs` files `< 1,000` lines |
