# Code Review Report & Open Issues (`CARBON`): Stateless Unified Broker & Kafka MVP

## Scope and Verdict

Reviewed commit range `90f71d770055f18aa40dde26c2c4c70727031687..17bd05a1780a452562fc5dc46fdafacf050381a5` on `feat/kafka` (5 commits, 57 files changed):

- `9820b7d7bd06ee6f569935739db5495f9a465fa4` — `feat: add stateless unified broker (lake-broker) and Kafka protocol MVP`
- `52bf34a8a0a22f998e08c07d6ea27ecf560de260` — `chore: cargo fmt`
- `170656ab58e50e9f71522a3fbe216e16137628ad` — `fix: resolve Kafka MVP audit findings (KB-001 through KB-008)`
- `a0e3925f687b8f8b787fc473fb1fe36c05e01117` — `fix: satisfy clippy::manual_flatten in kafka_mvp_integration`
- `17bd05a1780a452562fc5dc46fdafacf050381a5` — `fix: resolve second-pass Kafka MVP review findings (KB2-001 through KB2-004)`

Scope covers `components/broker-core`, `components/protocol-kafka`, `src/bin/lake-broker.rs`, core LakeStream storage/RPC/client hooks (`components/common`, `components/rpc`, `components/extent-node`, `components/stream-manager`, `components/client`), SQL migrations, `conf/lake-broker.toml`, `deploy/Dockerfile`, `deploy/helm/lake-stream`, and `tests/kafka_mvp_integration.rs`.

**Verdict: HOLD MERGE (NO-GO).** Two **P0** wire/data-correctness blockers (`KBC-001`, `KBC-002`), six **P1** coordinator consistency, resource lifecycle, VIP batching, DoS/OOM, and deployment/security blockers (`KBC-003`..`KBC-008`), and one **P2** protocol-fencing & long-poll efficiency issue (`KBC-009`) remain open at `17bd05a`.

### Baseline Checks Verified at `17bd05a`

| Check | Result |
| --- | --- |
| `cargo fmt --all -- --check` | Passed |
| `cargo clippy --locked --workspace --all-targets -- -D warnings` | Passed (0 warnings) |
| `cargo test --locked --workspace --lib` | Passed (266 unit tests, 0 failed) |
| `cargo test --locked --test kafka_mvp_integration` | Passed (6 integration tests, 0 failed) |
| Credential & secret hygiene (`AGENTS.md`) | Passed (no default object-store credentials or hardcoded secrets; `BrokerConfig` `Debug` redacts `mysql_password`) |

### What Holds Up Well

- **Zero-decompression `RecordBatch v2` data path (`components/broker-core/src/record_batch.rs`):** Validates magic v2, `batchLength` bounds, hardware `CRC32C` over `bytes[21..end]`, compression codec `0..=4`, and `offset_span` without decompressing payloads; `CreateTime` Fetch patches `baseOffset` and `partitionLeaderEpoch` outside the CRC region with zero CRC recomputation, while `LogAppendTime` sets attribute bit 3, rewrites `maxTimestamp`, and updates `CRC32C` in place.
- **Isolated MySQL schema & migrations (`components/broker-core/src/metadata.rs`, `V1__broker_initial_schema.sql`):** Uses a dedicated `broker_schema_history` table and `GET_LOCK('lake_broker_migrate', 30)` advisory lock so `lake-broker` coexists cleanly with `StreamManager` in the same database.
- **Prior audit fixes (`170656a`, `17bd05a`):** Active Primary quorum clamping on `ExtentNodeStore::handle_read`, `TRIM_REFRESH_TTL` enforcement on hot `Fetch`/`Produce`, `(broker_id, incarnation_id)` heartbeat fencing, KIP-511 `ApiVersions` v0 downgrade, byte-capped partition HWM reporting (`KB2-001`), 1-hop VIP forwarding loop guard (`KB2-002`), and monotonic cached `leader_epoch` (`KB2-004`) are solidly implemented.

### Summary of Open Issues

| ID | Severity | Area | Title |
| --- | --- | --- | --- |
| `KBC-001` | **P0** | Kafka TCP framing / pipelining | Non-cancellation-safe `read_exact` inside `tokio::select!` corrupts pipelined Kafka TCP connections |
| `KBC-002` | **P0** | `PartitionExtentCache` / `QueryOffset` | Stale `active_extent` cache permanently stalls consumers at epoch seal boundaries, and un-fenced `query_primary_offset` leaks non-quorum Secondary or frozen offsets after Primary failover |
| `KBC-003` | **P1** | `GroupCoordinator` persistence | Concurrent unlocked `persist_group_snapshot` transactions regress MySQL group state out of order (or deadlock), and `BLOB` caps member metadata/assignments at 64 KiB |
| `KBC-004` | **P1** | `GroupCoordinator` semantics | KIP-345 static-member replacement drops in-flight waiters with `REBALANCE_IN_PROGRESS (27)` instead of `FENCED_INSTANCE_ID (82)`, and `OffsetCommit` allows empty-`member_id` / active-group standalone commits |
| `KBC-005` | **P1** | `TopicCatalog` / `DeleteStream` / errors | `delete_topic_inner` deletes MySQL topic rows before `cleanup_streams` and swallows `DeleteStream` errors (short-circuiting `KB2-003`); `BrokerError::Storage` maps transient errors to non-retriable `UNKNOWN_SERVER_ERROR (-1)` |
| `KBC-006` | **P1** | VIP mode (`advertise_vip`) | Multi-group batched `OffsetFetch` (v8+) and `DescribeGroups` bypass forwarding and fail non-local groups with `NOT_COORDINATOR (16)` |
| `KBC-007` | **P1** | Memory / DoS protection | Upfront `BytesMut::zeroed(frame_len)` up to `100 MiB` with unbounded connections and no read timeout enables trivial pod OOM kills |
| `KBC-008` | **P1** | Helm / Config / Security | Unescaped `${MYSQL_PASSWORD}` and world-readable `/tmp/lake-broker.toml` in `configmap-broker.yaml`, unencoded credentials in `mysql_url()`, external `/metrics` exposure on `LoadBalancer` Service, and missing `NetworkPolicy` |
| `KBC-009` | **P2** | Protocol validation & Fetch fairness | Unchecked `api_version` bounds, `FindCoordinator` `key_type != 0` false-positive success, unrejected transactional/control/empty batches, and `min_bytes` long-poll read amplification without KIP-74 partition rotation |

Severity definitions:
- **P0**: Wire-protocol corruption or read/write data-correctness blocker (dropped/corrupted TCP streams, permanently stalled consumers, or exposure of un-quorumed offsets).
- **P1**: Production blocker affecting coordinator durability/convergence, resource leaks, VIP compatibility, OOM resilience, security, or Kubernetes deployment.
- **P2**: Protocol fencing edge case, fairness gap, or read-amplification inefficiency.

---

## P0 — Wire-Protocol & Data-Correctness Blockers

### `KBC-001` — P0: Non-cancellation-safe `read_exact` inside `tokio::select!` corrupts pipelined Kafka TCP connections

- **Status:** `[ ]` Open
- **References:**
  - `components/protocol-kafka/src/server.rs:184-242` (`serve_connection`)
  - `components/protocol-kafka/src/codec.rs:17-80` (`read_first_kafka_frame`, `read_kafka_frame`, `read_kafka_frame_body`)

**Mechanism:**
`serve_connection` multiplexes frame reads and ordered response writes (`FuturesOrdered`) inside a single `tokio::select!` loop:

```rust
tokio::select! {
    frame_res = async {
        if first_read {
            read_first_kafka_frame(&mut reader, max_request_bytes).await
        } else {
            match read_kafka_frame(&mut reader, max_request_bytes).await {
                Ok(Some(raw)) => Ok(FirstRead::Frame(raw)),
                Ok(None) => Ok(FirstRead::Eof),
                Err(e) => Err(e),
            }
        }
    }, if !read_eof && in_flight.len() < MAX_IN_FLIGHT_PER_CONN => { ... }

    Some(resp_res) = in_flight.next(), if !in_flight.is_empty() => { ... }
}
```

Inside `read_kafka_frame` and `read_kafka_frame_body`, stack-local buffers (`let mut len_buf = [0u8; 4]` and `let mut body = BytesMut::zeroed(frame_len)`) are filled via `AsyncReadExt::read_exact(&mut reader, ...).await`. In Tokio, **`read_exact` is explicitly not cancellation-safe**.

Whenever a client pipelines `>= 2` requests on one TCP connection (standard behavior for `librdkafka` / `confluent-kafka` and Java `KafkaProducer` / `KafkaConsumer`, where `max.in.flight.requests.per.connection` defaults to `5`):
1. Request 1 is admitted into `in_flight` (`!in_flight.is_empty()` is now `true`).
2. Request 2 arrives split across multiple TCP segments (e.g., a 16 KiB `ProduceRequest` over Ethernet MTU 1500).
3. Branch 1 (`read_kafka_frame`) reads the 4-byte `len_buf` and the first `1456` bytes of `body` from the socket into its local `BytesMut`, then yields `Poll::Pending` awaiting the next TCP segment.
4. Request 1 finishes in `in_flight.next()` and wins `tokio::select!`, **dropping the Branch 1 future mid-`read_exact`**.
5. The `1460` bytes already drained from the kernel socket buffer are lost with the dropped future. On the next loop iteration, `read_kafka_frame` reads bytes `1460..1464` of Request 2's body as the 4-byte `frame_len` of a new frame.

Existing tests in `tests/kafka_mvp_integration.rs` did not trigger this because `RawKafkaClient::call` is strictly sequential (`1` request in flight) and the `confluent-kafka` loop awaits each `producer.send(...).await.unwrap().get().await` individually over loopback (`MTU 65536`).

**Impact:**
Under real network MTUs and normal pipelined producer/consumer traffic, TCP streams desynchronize mid-frame, causing spurious `kafka frame length ... exceeds limit` / `unsupported kafka api_key` disconnects or mis-parsed request headers and lost pipelined writes.

**Required remediation:**
1. Replace `read_exact` inside `tokio::select!` with a cancellation-safe stateful decoder backed by a persistent `BytesMut` buffer owned outside `tokio::select!` (`reader.read_buf(&mut read_buf).await` + non-blocking frame slicing once `read_buf.len() >= 4 + frame_len`, or `tokio_util::codec::FramedRead`), **or**
2. Split each connection into a dedicated reader task (pushing decoded requests or `(corr_id, oneshot::Receiver)` slots into a bounded `mpsc::channel(MAX_IN_FLIGHT_PER_CONN)`) and a dedicated writer task draining responses in FIFO order.

**Acceptance criteria:**
- Deterministic unit/integration test that pipelines `>= 16` multi-kilobyte `Produce` / `Fetch` requests over a TCP connection while writing request frames in fragmented chunks (e.g., `100`-byte writes with short yields while earlier `in_flight` futures resolve concurrently), verifying 100% of responses arrive intact in strict FIFO order without connection drops.

---

### `KBC-002` — P0: Stale `PartitionExtentCache` (`active_extent`) permanently stalls consumers at epoch seal boundaries, and un-fenced `ClusterClient::query_primary_offset` leaks non-quorum Secondary or frozen offsets after Primary failover

- **Status:** `[ ]` Open
- **References:**
  - `components/broker-core/src/storage.rs:37-46`, `312-366` (`CachedPartitionState::find_covering_extent`, `PartitionLogManager::fetch_partition`)
  - `components/client/src/lib.rs:2581-2623` (`ClusterClient::query_primary_offset`)
  - `components/extent-node/src/store/read.rs:55-103`, `268-297` (`ExtentNodeStore::handle_read`, `ExtentNodeStore::handle_query_offset`)

**Mechanism:**
Two cache-invalidation holes occur whenever StreamManager seals an epoch (`Seal-and-New`, node isolation/drain, or Primary failover) and places the new `Active` Primary on a different ExtentNode (`Node B`) while the former Primary (`Node A`) remains alive:

1. **Permanent `Fetch` stall on `PartitionExtentCache` (`storage.rs:335-345`):**
   - Suppose Extent 1 (`[0, 50)`, Epoch 1, Primary = `Node A`) is cached in `CachedPartitionState.active_extent` on Broker 1 with `ext.state == ExtentState::Active`.
   - StreamManager seals Extent 1 at `end_offset = 50` and allocates Extent 2 (`[50, ...)`, Epoch 2, Primary = `Node B`), where producers append offsets `50..200`.
   - `Node A` remains alive and still holds sealed Extent 1 (`[0, 50)`) in RAM (until S3 flush + TTL eviction, or indefinitely for `StorageClass::Memory`). If `Node A` was not selected for Epoch 2, `stream.epoch()` on `Node A` remains `1` and `hwm` on `Node A` remains `50`.
   - When a consumer on Broker 1 fetches `cursor = 50`, `find_covering_extent(50)` returns stale Extent 1 (`50 >= 0`). `read_extent_bounded` sends `Read(ExtentId(1), offset = 50, max_offset = 0)` to `Node A`.
   - On `Node A`, `ExtentNodeStore::handle_read` sees `extent.is_sealed() == true` (`active_primary_quorum_end = None`), `read_wire_slice` sees `offset (50) >= effective_end (50)`, and `Node A` returns `ReadResp { entry_count: 0, high_watermark: Offset(50) }` with **no error**.
   - In `PartitionLogManager::fetch_partition`:
     ```rust
     let rollover_detected = ext.state == ExtentState::Active
         && recs.is_empty()
         && hwm.0 > cursor;
     if rollover_detected
         || (ext.state == ExtentState::Active && recs.is_empty() && cursor > hwm.0)
     ```
     Because `hwm.0 == cursor` (`50 == 50`), both conditions are **`false`**. `fetch_partition` treats `50` as `authoritative_hwm`, keeps Extent 1 cached as `Active`, never calls `StreamManager::Seek`, and returns `(records = [], high_watermark = 50)` **forever** while Epoch 2 advances on `Node B`.

2. **Missing `NotPrimary` / seal fencing on `query_primary_offset` (`client/src/lib.rs:2597-2606`, `extent-node/src/store/read.rs:268-297`):**
   - `ClusterClient::query_primary_offset` matches on `StorageError::NotPrimary` (`lib.rs:2604`) expecting `en.query_offset(stream_id)` to reject stale routes.
   - However, unlike `ExtentNodeStore::handle_lookup_timestamp` (`read.rs:353-369`, which checks `primary_replica_at` and `stream.is_epoch_sealed(epoch)` and returns `ErrorCode::NotPrimary`), `ExtentNodeStore::handle_query_offset` (`read.rs:283-287`) **never returns `NotPrimary`**:
     ```rust
     let cur_epoch = stream.epoch();
     let offset = match self.primary_replica_at(stream_id, cur_epoch) {
         Some(replica) => stream.quorum_committed_offset(cur_epoch, replica.is_standalone()),
         None => stream.max_offset(),
     };
     ```
   - When `ClusterClient.routes` on a consumer/observer broker still points to `Node A` after an epoch change:
     - If `Node A` was excluded from Epoch 2, `Node A` returns `Ok(Offset(50))` forever — freezing `ListOffsets(LATEST / -1)`, cold-S3 `Fetch` `high_watermark`, and byte-capped `partition_bounds` at Epoch 1's seal offset.
     - If `Node A` became a **Secondary** in Epoch 2, `primary_replica_at` is `None` and `handle_query_offset` returns `Ok(stream.max_offset())` — exposing **un-quorumed** Secondary local appends (re-opening `KB-001` on `ListOffsets(-1)`, cold `Fetch` HWM, and `partition_bounds`) or a lagging Secondary frontier.

**Impact:**
After any `Seal`, node drain (`IsolateNode`), or Primary failover where the old Primary stays reachable, Kafka consumers reading through a warm broker permanently stall at the old epoch boundary, and `ListOffsets(-1)` / `Fetch` watermarks either freeze or expose uncommitted Secondary writes.

**Required remediation:**
1. **`Read` / `ReadResp` seal & Primary fencing:** Either add an `extent_sealed: bool` (or `active_primary: bool`) field to `ReadResp` in `protocol.fbs` — or when `max_offset == 0` (Active tail read) hits an extent that is now `is_sealed()` or a node that is no longer the unsealed Primary at `ext_epoch` and `emitted_count == 0`, return `ErrorCode::Sealed` / `ErrorCode::NotPrimary` so `PartitionLogManager::fetch_partition` invalidates `active_extent` and re-seeks via `StreamManager`.
2. **Fenced `query_primary_offset`:** Extend `QueryOffset` (or add a flag/expected `epoch` field where `epoch == 0` preserves legacy raw node-local behavior for `replication_integration` tests, while `query_primary_offset` passes `require_active_primary = true` / `route.epoch`) so `ExtentNodeStore::handle_query_offset` returns `ErrorCode::NotPrimary` whenever `!primary_replica_at(stream_id, cur_epoch)` or `stream.is_epoch_sealed(cur_epoch)`.

**Acceptance criteria:**
- Integration test with 3 ExtentNodes (`RF = 2`) and 2 `lake-broker` instances:
  1. Broker 1 warms `PartitionExtentCache` and `ClusterClient.routes` by fetching `[0, 5)` from Epoch 1 (`Primary = EN1`).
  2. Seal Epoch 1 (or `IsolateNode(EN1)` while keeping `EN1` process alive) so Epoch 2 moves Primary to `EN2`/`EN3`; produce `[5, 10)` via Broker 2.
  3. Verify `Fetch(offset = 5)` and `ListOffsets(-1)` on Broker 1 immediately discover `[5, 10)` and report `high_watermark == 10` without stalling at `5`.
- Unit test on `ExtentNodeStore`: verify `query_primary_offset` against a demoted Secondary (`RF = 2`) with un-quorumed forwarded bytes returns `NotPrimary` (and refreshes to the real Primary) rather than exposing `stream.max_offset()`.

---

## P1 — Coordinator, Lifecycle, VIP, Resource & Deployment Blockers

### `KBC-003` — P1: Concurrent unlocked `persist_group_snapshot` transactions in `GroupCoordinator` regress MySQL state out of order (or deadlock), and `BLOB` caps member metadata/assignments at 64 KiB

- **Status:** `[ ]` Open
- **References:**
  - `components/broker-core/src/coordinator.rs:543-558`, `971-1005`, `1180-1214`, `1363-1383`, `1705-1744`, `1928-1993` (`GroupCoordinator`, `deliver_join_completion`, `persist_group_snapshot`)
  - `components/broker-core/migrations/V1__broker_initial_schema.sql:57-69` (`broker_group_member`)

**Mechanism:**
1. **Out-of-order concurrent snapshot transactions:** `join_group` (`971-1005`), `sync_group` (`1180-1214`), `leave_group` (`1363-1383`), and the background 50ms `sweep_groups` task (`543-558`) each mutate `GroupEntry` under the synchronous `self.groups.lock()`, construct a `PersistedGroupSnapshot`, **release `self.groups.lock()`**, and then execute `persist_group_snapshot(&self.store, &snap).await` concurrently across arbitrary `MySqlPool` connections with **no per-group async serialization and no SQL version guard**:
   ```sql
   INSERT INTO broker_consumer_group ... ON DUPLICATE KEY UPDATE state = VALUES(state), generation_id = VALUES(generation_id), ...;
   DELETE FROM broker_group_member WHERE group_id = ?;
   INSERT INTO broker_group_member ...;
   ```
   If `deliver_join_completion` (`CompletingRebalance` at `gen = N`, empty assignments) experiences a slightly slower MySQL connection than an immediately following `SyncGroup` (`Stable` at `gen = N`, populated assignments) or `LeaveGroup` (`PreparingRebalance` / `Empty`), the older `CompletingRebalance` transaction commits **last** and overwrites MySQL with stale state and wiped assignments. Concurrent `DELETE FROM broker_group_member WHERE group_id = ?` + `INSERT` across two connections for the same `group_id` can also trigger InnoDB gap-lock deadlocks, which `deliver_join_completion` / `sync_group` treat as fatal errors that evict the group and return `UNKNOWN_SERVER_ERROR`.
2. **64 KiB `BLOB` column truncation/rejection:** `broker_group_member.subscription_meta` and `assignment` (`V1__broker_initial_schema.sql:64-65`) are declared as `BLOB` (`65,535` bytes max). Consumer groups subscribing to hundreds of topics or carrying sticky-assignor / Kafka Streams `userData` exceed 64 KiB and fail `INSERT` under MySQL 8.4 `STRICT_TRANS_TABLES`.

**Impact:**
Coordinator failover after an out-of-order snapshot commit restores wiped assignments or departed members, and large consumer groups fail rebalance persistence with `UNKNOWN_SERVER_ERROR`.

**Required remediation:**
1. Serialize persistence per `group_id` using a per-group async `tokio::sync::Mutex` (or monotonic `state_version: u64` per `GroupEntry` enforced in SQL so stale snapshots never overwrite newer state, executing `DELETE`/`INSERT` on `broker_group_member` only when the `broker_consumer_group` version guard matches).
2. Change `subscription_meta` and `assignment` in `V1__broker_initial_schema.sql` from `BLOB` to `MEDIUMBLOB` (`16 MiB`).

**Acceptance criteria:**
- Concurrent stress test driving rapid `JoinGroup` + `SyncGroup` + `LeaveGroup` + sweeper ticks on a single group without deadlocks, verifying persisted MySQL state always matches the latest in-memory `GroupEntry`.
- Integration/unit test persisting a `> 100 KiB` member assignment through `SyncGroup` and verifying `DescribeGroups` / failover hydration restores the exact bytes.

---

### `KBC-004` — P1: KIP-345 static-member replacement drops in-flight waiters with `REBALANCE_IN_PROGRESS (27)` instead of `FENCED_INSTANCE_ID (82)`, and `OffsetCommit` skips membership checks on empty `member_id`

- **Status:** `[ ]` Open
- **References:**
  - `components/broker-core/src/coordinator.rs:792-835`, `866-880`, `1006-1024`, `1215-1230` (`join_group`, `sync_group`)
  - `components/broker-core/src/coordinator.rs:1409-1431` (`offset_commit`)

**Mechanism:**
1. **Unfenced static waiter drop:** When a static member (`group_instance_id = Some(inst_id)`) rejoins with a new/empty `member_id` (`coordinator.rs:804` in `StaticFastRejoin`, or `870` in the standard rebalance path), `group.members.remove(&old_id)` drops `old_member.awaiting_join` and `old_member.awaiting_sync` without sending `ERR_FENCED_INSTANCE_ID (82)`. The old member's blocked `rx.await` (`1008-1022` / `1217-1229`) hits `Err(_)` and returns **`ERR_REBALANCE_IN_PROGRESS (27)`**. Per KIP-345, `REBALANCE_IN_PROGRESS` instructs a Kafka client to immediately re-send `JoinGroup` with its `group_instance_id`, fencing the newly joined instance and causing an infinite rebalance ping-pong between duplicate pods until one pod is killed.
2. **`OffsetCommit` validation gaps (`coordinator.rs:1409-1431`):**
   - Line `1412`: `if !member_id.is_empty() && !group.members.contains_key(member_id)` skips membership verification when `generation_id >= 0` and `member_id == ""`, allowing a non-member request with matching `generation_id` to overwrite offsets.
   - When `generation_id < 0` (standalone/admin commit), `offset_commit` accepts the commit even when `group.state` is `Stable` / `PreparingRebalance` / `CompletingRebalance` with active members (Kafka only permits `generation_id < 0` commits when `group.state == GroupState::Empty`).

**Impact:**
Overlapping static consumer pods (e.g., rolling StatefulSet/Deployment replacement before TCP close) can enter an unbounded rebalance storm instead of fencing the old pod; active group offsets are not protected from empty-`member_id` or standalone commits.

**Required remediation:**
1. Before removing `old_id` on `group_instance_id` replacement (in both `StaticFastRejoin` and rebalance paths), explicitly send `ERR_FENCED_INSTANCE_ID (82)` on `old_member.awaiting_join` and `old_member.awaiting_sync`. Also verify `group_instance_id` fencing on `offset_commit` when `OffsetCommitRequest` (v7+) supplies `group_instance_id`.
2. In `offset_commit`: when `generation_id >= 0`, reject `member_id.is_empty() || !group.members.contains_key(member_id)` with `ERR_UNKNOWN_MEMBER_ID`; when `generation_id < 0`, reject non-`Empty` groups (`!group.members.is_empty()`) with `ERR_UNKNOWN_MEMBER_ID` (or `ERR_ILLEGAL_GENERATION` / `ERR_REBALANCE_IN_PROGRESS`).

**Acceptance criteria:**
- Integration test where static consumer `A` (`group_instance_id = "inst-1"`) is blocked awaiting `JoinGroup` (waiting for a second member) when replacement static consumer `B` (`group_instance_id = "inst-1"`, `member_id = ""`) sends `JoinGroup`: assert `A` immediately receives `FENCED_INSTANCE_ID (82)` while `B` completes rebalance cleanly.
- Unit/integration test asserting `OffsetCommit(generation_id = gen, member_id = "")` returns `UNKNOWN_MEMBER_ID (25)` and `OffsetCommit(generation_id = -1)` on a `Stable` group is rejected.

---

### `KBC-005` — P1: `TopicCatalog::delete_topic_inner` deletes MySQL topic rows before `cleanup_streams` and swallows `DeleteStream` errors; `BrokerError::Storage` maps transient errors to non-retriable `UNKNOWN_SERVER_ERROR (-1)`

- **Status:** `[ ]` Open
- **References:**
  - `components/broker-core/src/catalog.rs:388-446` (`delete_topic_inner`, `cleanup_streams`)
  - `components/protocol-kafka/src/error_codes.rs:21-40` (`broker_error_to_kafka_code`)
  - `components/protocol-kafka/src/handlers/fetch.rs:251-269` (`execute_fetch_pass`)

**Mechanism:**
1. **Broken fail-closed deletion chain:** Commit `17bd05a` (`KB2-003`) updated `StreamManagerStore::handle_delete_stream` and `ExtentNodeStore::handle_delete_stream` to fail closed so SM retains `stream`/`extent` metadata on replica timeout or S3 delete failure. However, `TopicCatalog::delete_topic_inner` (`catalog.rs:388-446`) still:
   - Commits `DELETE FROM broker_topic WHERE topic_id = ?` (cascading `DELETE FROM broker_partition` and permanently erasing the `topic -> stream_id` mapping) **first**, and
   - Calls `self.cleanup_streams(&info.partitions).await` **afterwards**, logging a `warn!` and returning `Ok(())` when `client.delete_stream(sid)` fails.
   Thus, whenever `DeleteStream` fails closed on SM/EN/S3, `DeleteTopics` still returns `error_code = NONE (0)` to the Kafka admin client while permanently orphaning the LakeStream streams, EN RAM arenas, and S3 objects with no retry path.
   Additionally, during the window between `tx.commit()` and `cleanup_streams` completing, a second broker holding a `< 2s` cached `TopicInfo` can still append records to the old `stream_id` and ACK `Produce` (`error_code = 0`) moments before `cleanup_streams` destroys that stream.
2. **Non-retriable Kafka error mapping (`error_codes.rs:35-39`):**
   ```rust
   BrokerError::Storage { .. }
   | BrokerError::Database { .. }
   | ... => UNKNOWN_SERVER_ERROR,
   ```
   In Apache Kafka's client specification (`Errors.UNKNOWN_SERVER_ERROR = -1`), `-1` is a **fatal non-retriable error**. Mapping `StorageError::Network`, `NotPrimary`, `Sealed`, `ExtentFull`, and `UnknownStream` (including `Fetch` on a just-recreated topic at `fetch.rs:251-260`) to `-1` causes `KafkaProducer` and `KafkaConsumer` to abort instead of refreshing metadata and retrying.

**Impact:**
Transient EN/S3 errors during `DeleteTopics` silently leak storage and memory despite `KB2-003`; transient LakeStream failover or cross-broker topic recreate causes non-retriable `-1` failures on Kafka clients.

**Required remediation:**
1. In `TopicCatalog::delete_topic_inner`: transition `broker_topic.state` to a `TOPIC_STATE_DELETING (2)` tombstone (hiding it from `load_topic_*` / `list_topics` while keeping `broker_partition` intact), execute `delete_stream` for all partitions (treating `StorageError::UnknownStream` as idempotent success so retries after partial failure work), and commit the final `DELETE FROM broker_topic` **only after** all backing streams are confirmed deleted (returning an error on `DeleteTopics` if any stream deletion fails).
2. In `broker_error_to_kafka_code`: map `BrokerError::Storage { source }` by variant (`UnknownStream` -> `UNKNOWN_TOPIC_OR_PARTITION (3)`, `RecordTooLarge` -> `MESSAGE_TOO_LARGE (10)` / `RECORD_LIST_TOO_LARGE (18)`, `Network` / `Timeout` -> `REQUEST_TIMED_OUT (7)`, `NotPrimary` / `Sealed` / `EpochStale` -> `NOT_LEADER_OR_FOLLOWER (6)`). In `fetch.rs`, retry once or return `UNKNOWN_TOPIC_OR_PARTITION (3)` after evicting a stale `UnknownStream`.

**Acceptance criteria:**
- Integration test where `DeleteStream` fails (e.g., S3 object delete error or unreachable EN): assert `DeleteTopics` returns a non-zero error code, `broker_partition` rows remain recorded for retry, and a subsequent `DeleteTopics` (or retry once S3/EN recovers) cleans up both LakeStream streams and `broker_topic` rows.
- Unit test verifying `broker_error_to_kafka_code` maps transient `StorageError` variants to retriable Kafka error codes (`3`, `6`, `7`, `18`).

---

### `KBC-006` — P1: VIP mode (`advertise_vip`) fails batched multi-group `OffsetFetch` (v8+) and `DescribeGroups` with `NOT_COORDINATOR (16)`

- **Status:** `[ ]` Open
- **References:**
  - `components/protocol-kafka/src/dispatch.rs:458-551` (`ApiKey::OffsetFetch`, `ApiKey::DescribeGroups`)
  - `components/protocol-kafka/src/handlers/groups.rs:43-79` (`handle_find_coordinator`)
  - `components/broker-core/src/coordinator.rs:1487-1493`, `1608-1624` (`offset_fetch`, `describe_groups`)

**Mechanism:**
When `advertise_vip` is configured (the default mode in `deploy/helm/lake-stream/templates/configmap-broker.yaml`), `handle_find_coordinator` advertises `BrokerId(1)` at the shared VIP for **every** `group_id`. Standard Kafka `AdminClient` implementations (`describeConsumerGroups(Collection)`, `listConsumerGroupOffsets(Map)`) group requests by coordinator `node_id` and therefore batch multiple groups into a single `DescribeGroupsRequest` (`req.groups.len() > 1`) or `OffsetFetchRequest` v8+ (`req.groups.len() > 1`).

In `dispatch.rs`, forwarding is enabled **only when `req.groups.len() == 1`**:

```rust
let single_group = if api_version >= 8 {
    (req.groups.len() == 1).then(|| req.groups[0].group_id.0.as_str())
} else {
    Some(req.group_id.0.as_str())
};
```

When `req.groups.len() > 1`, `dispatch.rs` falls back to `HandleLocal`, and `GroupCoordinator::offset_fetch` / `describe_groups` immediately fail every group hashed to another pod with `ERR_NOT_COORDINATOR (16)`. When the client refreshes `FindCoordinator`, it receives the exact same `BrokerId(1)` VIP and fails again in a loop.

**Impact:**
Multi-group admin/monitoring tools (`kafka-consumer-groups.sh`, Prometheus Kafka lag exporters, Confluent/Java `AdminClient`) fail intermittently or permanently on `replicas >= 2` VIP deployments.

**Required remediation:**
- For `DescribeGroups` (`req.groups.len() > 1`) and `OffsetFetch` v8+ (`req.groups.len() > 1`) in VIP mode (`allow_forward && ctx.config.advertise_vip.is_some()`): partition requested groups by `ctx.registry.owner_for_group(gid)`, handle locally owned groups locally, forward single-owner sub-requests (with `INTERNAL_FORWARD_MAGIC`) concurrently to each remote owning pod, and merge per-group results in request order (mapping any failed forward to per-group `NOT_COORDINATOR`).

**Acceptance criteria:**
- Extend `test_stateless_deployment_vip_mode_and_coordinator_forwarding` with 2+ groups that hash to **different** owning pods (`owner_for_group(g1) != owner_for_group(g2)`), send a single batched `OffsetFetchRequest` v8 (`groups = [g1, g2]`) and `DescribeGroupsRequest` v5 (`groups = [g1, g2]`) to one pod, and assert both groups return `error_code == 0` with accurate offsets and members.

---

### `KBC-007` — P1: Upfront `100 MiB` zeroed frame allocation with unbounded connections and no read timeout enables trivial pod OOM kills

- **Status:** `[ ]` Open
- **References:**
  - `components/protocol-kafka/src/codec.rs:62-80` (`read_kafka_frame_body`)
  - `components/protocol-kafka/src/server.rs:76-101`, `159-234` (`KafkaServer::start`, `serve_connection`)
  - `components/broker-core/src/config.rs:13`, `73-74` (`DEFAULT_MAX_REQUEST_BYTES = 100 MiB`)
  - `deploy/helm/lake-stream/values.yaml:210-216` (`memory: 2Gi`)

**Mechanism:**
1. Immediately upon reading a 4-byte length header `frame_len <= max_request_bytes` (`100 MiB` by default), `read_kafka_frame_body` executes `BytesMut::zeroed(frame_len)`, allocating and page-faulting the entire `100 MiB` buffer in physical RSS before a single payload byte arrives.
2. `KafkaServer::start` accepts unbounded concurrent TCP connections (`max_connections` is not enforced), and `serve_connection` imposes no read/idle timeout while waiting for frame bytes.

**Impact:**
25 Slowloris TCP connections each sending 4 bytes (`[0x06, 0x40, 0x00, 0x00]`) and stalling immediately fault `2.5 GiB` of physical memory, triggering a Linux kernel OOMKill of the default `2Gi` `lake-broker` container.

**Required remediation:**
1. Do not pre-zero `frame_len` upfront: grow the per-connection read buffer incrementally via chunked reads (e.g., `BytesMut::with_capacity(frame_len.min(64 * 1024))` + `read_buf` / bounded reservation) and/or enforce a node-wide in-flight request byte semaphore (`max_in_flight_request_bytes`, e.g., `512 MiB`).
2. Add configurable `max_connections` (e.g., default `4096`) and a per-frame read timeout (once `> 0` frame bytes are buffered without completing the frame, e.g., `30s`) in `BrokerConfig` and `KafkaServer`.

**Acceptance criteria:**
- Unit test verifying a client advertising a `50 MiB` frame header and stalling after `16` bytes does not allocate `50 MiB` upfront and is disconnected after the frame read timeout.

---

### `KBC-008` — P1: Helm `configmap-broker.yaml` secret escaping/permissions, unencoded `BrokerConfig::mysql_url()`, external `/metrics` Service exposure, and missing `NetworkPolicy`

- **Status:** `[ ]` Open
- **References:**
  - `deploy/helm/lake-stream/templates/configmap-broker.yaml:17-45`
  - `deploy/helm/lake-stream/templates/configmap-sm.yaml:12-23` (existing hardened reference)
  - `deploy/helm/lake-stream/templates/broker-deployment.yaml:118-137`
  - `deploy/helm/lake-stream/templates/networkpolicy.yaml:1-190`
  - `components/broker-core/src/config.rs:124-134` (`BrokerConfig::mysql_url`)

**Mechanism:**
1. **Shell/TOML injection & `0644` secret file permissions (`configmap-broker.yaml:19-43`):** Unlike `configmap-sm.yaml` (which sets `umask 077`, escapes `\` and `"` in `MYSQL_PASSWORD`, and uses `required "mysql.host is required" ... | quote`), `configmap-broker.yaml` writes `/tmp/lake-broker.toml` with default `umask` (`0644`, world-readable inside the container) and interpolates `mysql_password = "${MYSQL_PASSWORD}"` raw inside an unquoted `<<EOF` heredoc. Any password containing `"`, `\`, `$`, or `` ` `` corrupts the TOML or triggers bash expansion/command substitution on startup. `configmap-broker.yaml` also omits `otlp_endpoint`.
2. **Unencoded MySQL URL (`config.rs:124-134`):** `BrokerConfig::mysql_url()` formats `mysql://{}:{}@{}:{}/{}` without URL percent-encoding `mysql_user` or `mysql_password`. Passwords containing `@`, `#`, `?`, `/`, or `%` fail `sqlx` and `mysql_async::Opts::from_url` parsing.
3. **External Service exposes `/metrics` & `/readyz` (`broker-deployment.yaml:125-137`):** The single `{{ .Release.Name }}-broker` Service exposes both `kafka` (`9092`) and `health` (`9812`). Setting `broker.serviceType: LoadBalancer` or `NodePort` (the primary way external Kafka clients reach `advertiseVip`) exposes unauthenticated `/metrics` and `/readyz` on the external load balancer.
4. **Missing `NetworkPolicy` (`networkpolicy.yaml`):** When `networkPolicy.enabled: true` and `broker.enabled: true`, `stream-manager` and `extent-node` have strict default-deny `Ingress`/`Egress` `NetworkPolicy` manifests, whereas `lake-broker` has none (and if namespace default-deny policies exist, `lake-broker` pod-to-pod forwarding on `kafkaPort` needs explicit ingress/egress rules).

**Impact:**
Production MySQL passwords with punctuation fail broker startup; `/tmp/lake-broker.toml` is world-readable; external `LoadBalancer` deployments leak internal Prometheus metrics; `networkPolicy.enabled` leaves the client-facing broker tier unrestricted.

**Required remediation:**
1. Harden `configmap-broker.yaml` to match `configmap-sm.yaml`: add `umask 077`, escape `\`, `"`, `$`, and `` ` `` (or write config via quoted `<<'EOF'` template + safe env/TOML writer), validate `required "mysql.host is required"`, quote string values, and wire `otlp_endpoint`.
2. Percent-encode `mysql_user` and `mysql_password` via `urlencoding::encode` in `BrokerConfig::mysql_url()` (both `sqlx` and `mysql_async` decode percent-encoded URL credentials).
3. Split the broker health/metrics endpoint into a dedicated internal `ClusterIP` Service (or omit `health` from the client-facing `Service` since Prometheus scrapes pods directly via `prometheus.io/*` pod annotations).
4. Add a `{{ .Release.Name }}-broker` `NetworkPolicy` in `networkpolicy.yaml` (gated on `and .Values.networkPolicy.enabled .Values.broker.enabled`) allowing Kafka client ingress, metrics scrape ingress, DNS, MySQL, OTLP, `stream-manager`, `extent-node`, and peer `lake-broker` forwarding (`kafkaPort`).

**Acceptance criteria:**
- Unit test on `BrokerConfig::mysql_url()` verifying passwords containing `@`, `:`, `/`, `?`, `#`, `%`, `"`, and `$` round-trip cleanly through `mysql_async::Opts::from_url`.
- `helm template` check with `broker.enabled=true,broker.serviceType=LoadBalancer,networkPolicy.enabled=true` verifying `umask 077`, escaped password handling, no `health` port on the `LoadBalancer` Service, and a rendered `NetworkPolicy` for `lake-broker`.

---

## P2 — Protocol Fencing, Fairness & Efficiency Gaps

### `KBC-009` — P2: Unchecked `SUPPORTED_APIS` version bounds, `FindCoordinator` `key_type` false positives, unrejected transactional/control/empty batches, and `Fetch` long-poll read amplification

- **Status:** `[ ]` Open
- **References:**
  - `components/protocol-kafka/src/dispatch.rs:24-42`, `104-110` (`SUPPORTED_APIS`, `dispatch_request`)
  - `components/protocol-kafka/src/handlers/groups.rs:35-97` (`handle_find_coordinator`)
  - `components/broker-core/src/record_batch.rs:125-170` (`parse_and_validate_record_batches`)
  - `components/protocol-kafka/src/handlers/produce.rs:30` (`handle_produce`)
  - `components/protocol-kafka/src/handlers/fetch.rs:112-155`, `158-286` (`handle_fetch`, `execute_fetch_pass`)

**Mechanism:**
1. **Unchecked `api_version` range (`dispatch.rs:104-110`):** For non-`ApiVersions` requests, `dispatch_request` never verifies that `api_version` falls within `(min_v, max_v)` in `SUPPORTED_APIS`. For example, a client sending `Produce v13` decodes via `kafka-protocol` with an empty `topic_data.name` (v13 switched to `topic_id`) and fails with `INVALID_TOPIC_EXCEPTION` instead of `UNSUPPORTED_VERSION (35)` / connection rejection.
2. **`FindCoordinator` ignores `req.key_type` (`handlers/groups.rs:35-97`):** `FindCoordinatorRequest` v1+ carries `key_type` (`0 = GROUP`, `1 = TRANSACTION`, `2 = SHARE`). `handle_find_coordinator` ignores `key_type` and returns `NONE (0)` + a broker endpoint for transaction/share coordinators even though transactions and share groups are unsupported.
3. **Transactional, control, zero-record batches & invalid `acks` (`record_batch.rs:125-170`, `produce.rs:30`):**
   - `parse_and_validate_record_batches` does not reject `isTransactional` (`attributes & 0x10 != 0`), `isControlBatch` (`attributes & 0x20 != 0`), or `record_count == 0`, while `handle_fetch` ignores `req.isolation_level` (`READ_COMMITTED = 1`) and always stamps `aborted_transactions = Some(vec![])` and `last_stable_offset = high_watermark`.
   - `handle_produce` does not reject `req.acks` outside `{-1, 0, 1}` with `INVALID_REQUIRED_ACKS (21)`.
4. **Long-poll `min_bytes` read amplification & missing KIP-74 server-side rotation (`handlers/fetch.rs:112-286`):**
   - When `min_bytes > 0` and partitions currently hold `0 < total_bytes < min_bytes`, `handle_fetch` runs `execute_fetch_pass` (reading and patching batches from ExtentNodes and incrementing `fetch_bytes_total`), discards the result, and repeats the full ExtentNode read every `50ms` (`CROSS_BROKER_POLL_INTERVAL`) until `min_bytes` or `max_wait_ms` expires.
   - `execute_fetch_pass` always iterates `resolved` from index `0`, so clients that do not rotate partition order client-side can starve trailing partitions when partition 0 continuously fills `max_bytes`.

**Impact:**
Strict/newer Kafka clients hit confusing errors on unimplemented transactional/version edges; `min_bytes > 1` consumers cause up to `20x/sec` redundant ExtentNode reads and inflated `fetch_bytes_total` metrics during partial-batch waits.

**Required remediation:**
1. Validate `(api_key, api_version)` against `SUPPORTED_APIS` in `dispatch_request` before decoding `RequestHeader`.
2. In `handle_find_coordinator`, return `COORDINATOR_NOT_AVAILABLE (15)` (or `INVALID_REQUEST (42)`) when `api_version >= 1 && req.key_type != 0`.
3. Reject `isTransactional`, `isControlBatch`, and `record_count == 0` in `parse_and_validate_record_batches`; validate `matches!(req.acks, -1 | 0 | 1)` in `handle_produce` (`INVALID_REQUIRED_ACKS = 21`).
4. When waiting for `min_bytes > 1`, either check partition byte/offset availability before pulling payload slices until ready/deadline (incrementing `fetch_bytes_total` only once on the emitted response), and rotate the starting partition offset on `execute_fetch_pass` (or per-connection cursor) for KIP-74 fairness.

**Acceptance criteria:**
- Unit/wire tests asserting: (a) out-of-range `api_version` is rejected cleanly, (b) `FindCoordinator(key_type = 1)` returns non-zero error, (c) transactional/control/0-record batches and `acks = 2` are rejected on `Produce`, and (d) `Fetch(min_bytes = 4096, max_wait_ms = 250)` against a partition holding `100` bytes increments `fetch_bytes_total` only once for the final emitted response.
