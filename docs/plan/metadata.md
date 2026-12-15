# StreamManager Pluggable Metadata Layer (MySQL & OpenRaft + RocksDB) and Control-Plane Simplification

## 1. Motivation & Positioning

`StreamManager` currently stores all cluster, stream, extent, replica, and epoch-transition metadata in MySQL (or OceanBase in MySQL-compatible mode — `sqlx` + `refinery`). While an external HA relational database works well when customers already operate managed MySQL or a multi-AZ OceanBase cluster, HA MySQL is not always available in edge, standalone, or dedicated streaming deployments, and operating an external HA database cluster solely for `StreamManager` control-plane metadata adds significant operational overhead and availability risk.

At the same time, inspecting `StreamManager` and `ExtentNode` reveals accidental control-plane complexity accumulated from sequential socket handling and multi-master MySQL access:
- Each `ExtentNode` currently maintains **3 persistent TCP connections** (`heartbeat`, `update`, `progress`) plus **2 ephemeral TCP dialers** (`isolate_self`, `heal_replica`) to `StreamManager` solely to avoid head-of-line blocking on `StreamManager`'s sequential `serve_connection` loop.
- In multi-SM deployments, `StreamManager` currently executes `StreamManagerStore` Active-Active across all nodes against MySQL while using `stream_manager_leadership` only for `heartbeat_checker`, requiring cross-SM `SuspectRegistry` DB clock-polling, multi-SM `epoch_transition` lease competition, `N_sm * N_en` duplicate `EnClientPool` connections, and InnoDB row-lock (`1213`) contention.

This plan introduces:
1. **A pluggable `MetadataStore` abstraction** in [`components/stream-manager/src/metadata.rs`](../../components/stream-manager/src/metadata.rs) supporting both **MySQL / OceanBase (`mysql`)** and an embedded **OpenRaft + RocksDB (`raft`)** consensus backend.
2. **A unified Single-Leader `StreamManager` cluster model** across **both** `mysql` and `raft` backends: clients and `ExtentNode`s connect to any `StreamManager` node, Follower SMs transparently proxy frames to the active Leader over an internal `raft_port` (`9802`), and only the Leader executes `StreamManagerStore`, `EnClientPool`, `heartbeat_checker`, and a local `SuspectRegistry`.
3. **A single multiplexed `ExtentNode -> StreamManager` TCP session**: adding concurrent per-connection frame execution to [`components/server/src/handler.rs`](../../components/server/src/handler.rs) collapses all 5 `ExtentNode -> StreamManager` RPC paths onto **one** `request_id`-multiplexed `StreamClient` connection.

*(Note: `lake-broker` catalog and MQTT state in [`components/broker-core/src/metadata.rs`](../../components/broker-core/src/metadata.rs) remain on `BrokerMetadataStore` for now and are outside the scope of this `StreamManager` refactoring; MySQL 8.4 and OceanBase `>= 4.3.3` connector safeguards in `MySqlMetadataBackend` are preserved intact.)*

---

## 2. Technology Evaluation: Consensus & Embedded Storage

### 2.1 `openraft` vs. `raft` (`tikv/raft-rs`)

| Dimension | `openraft` (`0.10.2`) | `raft` / `tikv/raft-rs` (`0.7.0`) |
|---|---|---|
| **Maintenance & Rust Edition** | Actively maintained (v0.10.2 released Nov 2026); **Rust 2024 edition** (`MSRV 1.88`, matching LakeStream's `edition = "2024"` and `rust-version = "1.95"`). | Last crates.io release in **Mar 2023** (`0.7.0`); Rust 2018 edition. |
| **Execution Model** | **Tokio-native async** end-to-end. Built-in election/heartbeat timers, pipelined replication, Pre-Vote, leadership transfer, ReadIndex (`ensure_linearizable`), joint-consensus membership changes, and snapshot streaming. | **Synchronous `RawNode`** step-machine (`tick` / `ready` / `advance`), designed for multi-Raft engines driving thousands of regions on custom thread pools. |
| **Integration Surface** | Implement 3 traits: `RaftLogStorage` (+ `RaftLogReader`), `RaftStateMachine` (+ `RaftSnapshotBuilder`), and `RaftNetworkV2`. | Requires ~2,000+ LOC of custom async event-loop plumbing: proposal ID -> `oneshot` correlation, ReadIndex barrier queues, snapshot chunking, and conf-change state machines. |
| **Wire / Codec Coupling** | Pluggable (FlatBuffers for RocksDB rows, `RaftCommand`, and `PeerRpc`; `serde_json` for opaque OpenRaft consensus envelopes); zero protobuf dependency. | Coupled to legacy `protobuf` (v2) or `prost` (v0.11) message types. |

**Decision:** Adopt **`openraft 0.10.2`**. `StreamManager` requires a single consensus group (typically 3 or 5 nodes) strictly off the data path. `openraft 0.10` eliminates custom consensus driver boilerplate and integrates natively with Tokio and Serde.

### 2.2 RocksDB for Raft Log & State Machine

- **Scale fit:** Steady-state `Append` and `Read` traffic flows directly between clients and `ExtentNode`s. `StreamManager` handles control-plane operations (stream/extent lifecycle, batched progress reports, node heartbeats) at hundreds to low thousands of ops/s. However, at LakeStream's verified stream density (`40,000+` streams), historical `Flushed` S3 extent metadata and `epoch_transition_event` rows can reach **millions of records** prior to retention GC (`prune_expired_metadata`), making a pure in-memory state machine unsuitable.
- **Single `rocksdb::DB` (`0.25`) with Column Families:**
  - **Pros:** Single `raft_data_dir`, shared block cache, atomic cross-CF `rocksdb::WriteBatch` per `apply()` batch, bounded memory footprint via prefix/range iterators over big-endian composite keys, and zero-copy point-in-time `db.snapshot()` views for consistent non-blocking Raft snapshot generation and `REPEATABLE READ` timestamp seeks.
  - **Trade-offs:** Append-plus-purge Raft logs incur minor LSM compaction write amplification compared to a dedicated log engine, which is negligible at `StreamManager` control-plane write rates (especially once `Heartbeat` + `NodeMetrics` are combined into a single command and committed in batched `WriteBatch`es).

---

## 3. Target Architecture

```mermaid
flowchart LR
    Clients["ClusterClient / lake-broker / lsctl"]
    EN["ExtentNode (1 Multiplexed StreamClient)"]

    subgraph smCluster [StreamManager Cluster]
        FollowerSM["Follower SM (Multiplexed Server + SmRequestRouter)"]
        LeaderSM["Leader SM (Multiplexed Server + StreamManagerStore)"]
        FollowerRaft["OpenRaft + RocksDB (Follower)"]
        LeaderRaft["OpenRaft + RocksDB (Leader)"]
    end

    MySQL["MySQL / OceanBase (Optional Backend)"]

    Clients -->|"1 TCP Connection"| FollowerSM
    EN -->|"1 TCP Connection (Connect, Heartbeat, Lifecycle, Progress, Heal, Isolate)"| FollowerSM
    Clients -->|"1 TCP Connection"| LeaderSM

    FollowerSM -->|"PeerRpc::ForwardFrame (raft_port 9802)"| LeaderSM
    LeaderSM -->|"MetadataStore Facade"| LeaderRaft
    LeaderSM -.->|"When metadata_backend = mysql"| MySQL
    LeaderRaft -->|"AppendEntries / Snapshot (raft_port 9802)"| FollowerRaft
```

---

## 4. Detailed Design

### 4.1 Configuration & Workspace Dependencies

- **Workspace dependencies** ([`Cargo.toml`](../../Cargo.toml), [`components/stream-manager/Cargo.toml`](../../components/stream-manager/Cargo.toml)):
  - `openraft = { version = "0.10.2", default-features = false, features = ["tokio-rt", "serde", "type-alias"] }`
  - `openraft-rt-tokio = "0.10.2"`
  - `rocksdb = { version = "0.25", default-features = false, features = ["lz4", "zstd", "multi-threaded-cf"] }`
  - Reuse existing workspace `flatbuffers = "25.2.10"` (`flatc` codegen) for RocksDB state-machine rows, `RaftCommand`, and `PeerRpc`, plus `serde_json` for opaque OpenRaft consensus envelopes (zero new serialization crates).
- **`StreamManagerConfig` extensions** ([`components/common/src/config.rs`](../../components/common/src/config.rs), [`conf/stream-manager.toml`](../../conf/stream-manager.toml)):
  - `metadata_backend: MetadataBackendKind` (`Mysql` default, `Raft`; env `SM_METADATA_BACKEND`).
  - `raft_node_id: u64` (required `>= 1` in `Raft` mode; env `SM_RAFT_NODE_ID`).
  - `raft_port: u16` (internal SM-to-SM Raft + frame-forwarding port bound on `bind_ip` and advertised via `advertise_ip`; defaults to `9802`, and automatically binds ephemeral `0` when `port == 0 && raft_port == 9802` so multi-SM integration tests never collide).
  - `raft_data_dir: String` (RocksDB + snapshot directory; env `SM_RAFT_DATA_DIR`).
  - `raft_peers: Vec<RaftPeerConfig>` (`{ node_id: u64, raft_addr: String, rpc_addr: String }`, env `SM_RAFT_PEERS`).
  - Raft timing & compaction defaults:
    - `raft_heartbeat_interval_ms = 150`
    - `raft_election_timeout_min_ms = 450`
    - `raft_election_timeout_max_ms = 900`
    - `raft_snapshot_logs_threshold = 10_000`

### 4.2 Multiplexed SM Server & Single-Connection `ExtentNode` Session

- **Concurrent per-connection request execution ([`components/server/src/handler.rs`](../../components/server/src/handler.rs)):**
  - Add `.multiplexed(true)` to `ServerBuilder` for `StreamManager` (`ExtentNode` retains `.deferred(true)` for its coalesced `Append`/`Forward` data-plane batch fast path).
  - `serve_connection_multiplexed` splits each accepted TCP socket into a `FramedRead` reader task and a vectored `write_frames_vectored` writer task connected by an `mpsc` channel, dispatching `handler.handle_frame(frame)` concurrently under a per-connection semaphore (e.g., `256` in-flight requests). Responses return out-of-order carrying each request's `request_id`, matching `client::StreamClient`'s `pending` map demultiplexer.
- **Single-session `StreamManagerClient` ([`components/extent-node/src/stream_manager_client.rs`](../../components/extent-node/src/stream_manager_client.rs)):**
  - Replace the 3 independent `Framed<TcpStream>` loops (`heartbeat_loop`, `update_loop`, `progress_loop`) and 2 ephemeral TCP dialers (`isolate_self`, `heal_replica_via_addrs`) with a single session supervisor maintaining **one** `Arc<client::StreamClient>` to one `StreamManager` node (failing over round-robin across `stream_manager_addrs` only if the connection drops).
  - Execute the `Connect` handshake **once** per session establishment before sharing the connected `Arc<StreamClient>` across:
    1. Periodic `Heartbeat` task.
    2. Ordered extent lifecycle task (`UpdateExtentImmutable`, `UpdateExtentFlushed`) with bounded `pending_retry` replay across reconnects and shutdown barrier synchronization.
    3. Delta-batched `UpdateExtentProgressBatch` task (removing the obsolete single-entry `UpdateExtentProgress` path).
    4. `isolate_self` (`IsolateNode`) and `heal_replica` (`HealReplica`) calls.
  - Graceful `SIGTERM` shutdown executes deterministically over that single socket: `isolate_self` -> drain `UpdateExtentImmutable` -> drain S3 flushes -> drain `UpdateExtentFlushed` -> send `Disconnect` once -> close socket (eliminating the `shutting_down` duplicate-`Connect` race).
  - `ExtentNodeConfig::stream_manager_health_addrs` remains unchanged for HTTP `/readyz` checks.

### 4.3 Metadata Abstraction Layer (`MetadataStore`)

Refactor [`components/stream-manager/src/metadata.rs`](../../components/stream-manager/src/metadata.rs) into a clean backend-neutral hierarchy:
- **Shared domain types (`components/stream-manager/src/metadata/types.rs`, re-exported at `crate::metadata::*`):**
  - `StreamRow`, `ExtentRow`, `NodeRow`, `StreamReplicaRow`, `EpochTransitionRow`, `EpochTransitionEventRow`, `EpochSealResult`, `TransitionKind`, `ActivationState`, `Phase2State`, `TransitionAxis`, `DrainSafetyStatus`, `ClusterInventorySnapshot`, `MetadataGcStats`, `SealedOnlyStreamInfo`, `SeekTimestampDbResult`, and `can_transition*` state-machine guards.
- **MySQL backend (`components/stream-manager/src/metadata/mysql/`):**
  - Relocate the 8 existing SQL submodules (`streams.rs`, `nodes.rs`, `node_metrics_and_lease.rs`, `extent_lifecycle.rs`, `epoch_seal.rs`, `epoch_transition.rs`, `discovery.rs`, `progress_flush_and_gc.rs`) into `MySqlMetadataBackend` with zero SQL query changes.
  - Edit [`components/stream-manager/migrations/V1__initial_schema.sql`](../../components/stream-manager/migrations/V1__initial_schema.sql) in place to add `peer_addr VARCHAR(256) NOT NULL DEFAULT ''` to `stream_manager_leadership` so the MySQL lease holder advertises both its public `node_id` (`rpc_addr`) and internal `peer_addr` (`raft_port`) for Follower frame forwarding.
- **Unified `MetadataStore` facade ([`components/stream-manager/src/metadata.rs`](../../components/stream-manager/src/metadata.rs)):**
  - Wrap an enum (`MySql(MySqlMetadataBackend)` | `Raft(Arc<RaftMetadataBackend>)`) inside `#[derive(Clone)] pub struct MetadataStore`, avoiding `dyn` trait-object boxing overhead and supporting generic methods such as `seek_timestamp_with_hook<F, Fut>` cleanly.
  - Retain `MetadataStore::connect` / `connect_with_max_connections` / `migrate` (`migrate()` is a no-op on Raft), and add `StreamManager::metadata_store(&self) -> &MetadataStore` on [`StreamManager`](../../components/stream-manager/src/lib.rs) for backend-agnostic test assertions.

### 4.4 OpenRaft 0.10 + RocksDB Backend (`components/stream-manager/src/metadata/raft/`)

#### Deterministic Raft Command Model (`raft/types.rs`)
- Declare `SmRaftTypeConfig` via `openraft::declare_raft_types!` using standard single-leader-per-term `LeaderId = openraft::impls::leader_id_std::LeaderId<u64, u64>`, `D = StampedCommand`, `R = RaftResponse`, and `Node = SmPeerNode { raft_addr: String, rpc_addr: String }`.
- **Deterministic wall-clock stamping:** Every proposed write wraps `RaftCommand` in `StampedCommand { now_ms: u64, cmd: RaftCommand }`, where the Leader assigns `now_ms = max(unix_now_ms, last_stamped_ms)` **prior** to proposing to Raft. `RaftStateMachine::apply()` never calls `SystemTime::now()`, ensuring identical expiration, `immutable_at`, `flushed_at`, `lease_updated_at`, and GC behavior across all replicas and log replays.
- Combine `update_heartbeat` + `persist_node_metrics` into a single `RaftCommand::HeartbeatNode` command to cut steady-state heartbeat Raft log entries in half.

#### RocksDB Column Family & Composite Key Layout (`raft/schema.rs`)
All integer key components use **big-endian** encoding (`to_be_bytes()`) so RocksDB's bytewise comparator preserves numeric ordering; all domain/state-machine values are FlatBuffers binary buffers (additive schema evolution, zero-copy reads), while opaque OpenRaft metadata (`Vote`, `LogId`, `StoredMembership`) uses `serde_json`.

| Column Family | Key Layout | Value / Purpose |
|---|---|---|
| `raft_metadata` | `"vote"`, `"committed"`, `"last_purged"` | OpenRaft vote, committed log ID, and last purged log ID |
| `raft_logs` | `[log_index: u64 BE]` (`8 B`) | Serialized `EntryOf<SmRaftTypeConfig>` |
| `sm_metadata` | `"last_applied"`, `"last_membership"`, `"counters"`, `"inventory"` | Applied log ID, `StoredMembership`, monotonic IDs (`next_stream_id`, `next_transition_id`, `next_event_id`), and O(1) `ClusterInventorySnapshot` counters |
| `cf_streams` | `[stream_id: u32 BE]` (`4 B`) | `StoredStream` (includes `epoch`, `trim_offset`, `producer_state`, and embedded `next_extent_id` sequence) |
| `cf_stream_names` | `stream_name` (`UTF-8`) | `[stream_id: u32 BE]` unique secondary index |
| `cf_extents` | `[stream_id: u32 BE][extent_id: u32 BE]` (`8 B`) | `StoredExtent` (supports forward `ASC` prefix scans for `seek_extent` / `seek_timestamp` / GC and reverse `DESC` scans for `describe_stream_extents`) |
| `cf_hot_extents` | `[state: u8][stream_id: u32 BE][extent_id: u32 BE]` (`9 B`) | `HotExtentSummary` indexing **only** `Mutable` and `Immutable` extents (removed upon `Flushed`/delete so `heartbeat_checker`, `describe_nodes`, and `get_cluster_drain_safety` never scan millions of historical `Flushed` extents) |
| `cf_gc_expiry` | `[eligible_ts_ms: u64 BE][stream_id: u32 BE][extent_id: u32 BE]` (`16 B`) | Empty value; indexes `Flushed` extents and `Memory`-class `Immutable` extents for O(batch) candidate lookup in `prune_expired_metadata` |
| `cf_replicas` | `[stream_id: u32 BE][epoch: u32 BE][role: u8][node_addr UTF-8]` | `StoredReplica` (prefix scan yields replicas ordered by `role ASC`) |
| `cf_nodes` | `node_id` (`UTF-8`) | `StoredNode` (`addr`, `state`, `incarnation_id`, `last_heartbeat_ms`, `az`, `pg`) |
| `cf_node_metrics` | `node_id` (`UTF-8`) | `StoredNodeMetrics` |
| `cf_transitions` | `[stream_id: u32 BE][epoch: u32 BE][kind: u8]` (`9 B`) | `StoredEpochTransition` |
| `cf_transitions_non_terminal` | `[updated_at_ms: u64 BE][stream_id: u32 BE][epoch: u32 BE][kind: u8]` (`17 B`) | Empty value; present iff `!is_terminal()`, keeping reconciler sweeps and `get_commit_pending_extents` O(active_transitions) |
| `cf_transition_events` | `[stream_id: u32 BE][epoch: u32 BE][kind: u8][event_id: u64 BE]` (`17 B`) | `StoredTransitionEvent` (reverse prefix scan yields newest events first) |

#### Log Store, State Machine & Streaming Snapshots (`raft/log_store.rs`, `raft/state_machine.rs`)
- **`RocksLogStore`:** Implements `RaftLogStorage<SmRaftTypeConfig>` and `RaftLogReader<SmRaftTypeConfig>` (`read_vote`, `try_get_log_entries`, `truncate_after`, `purge`, `save_committed`).
- **Batched `apply()`:** Drains all ready committed entries from `apply<Strm>` into a **single `rocksdb::WriteBatch`** (updating domain CFs, secondary index CFs, `sm_metadata["inventory"]`, and `sm_metadata["last_applied"]`), commits durably to RocksDB, and only then dispatches each `RaftResponse` through its `responder`.
- **Transactional parity:** Enforces all existing metadata invariants identically inside single-threaded deterministic `apply()` (`bump_epoch_and_seal_allocate`, `bump_epoch_if_unready`, `CARBON-001` & `ISO-4` seal offset clamping, `record_extent_sealed`, `record_extent_flushed` causal validation, `epoch_transition` independent `activation_version` / `phase2_version` CAS, and `prune_expired_metadata` contiguous prefix trim).
- **Consistent snapshot reads (`RB-002`):** `seek_timestamp_with_hook` captures its consistent read view from a single `rocksdb::DB::snapshot()` prior to awaiting `after_sealed_query`, achieving lock-free `REPEATABLE READ` isolation in 100% safe Rust.
- **Bounded-memory file snapshots:** `type SnapshotData = tokio::fs::File`. `RaftSnapshotBuilder::build_snapshot()` iterates a point-in-time `db.snapshot()` inside `spawn_blocking`, streaming 64 KiB zstd-compressed records + a trailing `crc32fast` checksum to `{raft_data_dir}/snapshots/snap-{term}-{index}.snap`. A lightweight `parking_lot::RwLock<()>` (`snapshot_install_lock`) guards `db.snapshot()` acquisition (shared read lock, nanoseconds) against `install_snapshot` multi-batch CF replacement (exclusive write lock) so concurrent readers never observe partial state.

### 4.5 Internal Peer Transport, `SmRequestRouter` & Single-Leader Simplifications

```mermaid
sequenceDiagram
    participant C as Client / ExtentNode (1 Multiplexed Socket)
    participant F as Follower SM
    participant L as Leader SM (Raft or MySQL Lease)
    participant B as MetadataStore (OpenRaft+RocksDB or MySQL)
    participant EN as Target ExtentNodes

    C->>F: TCP Frame (request_id = N)
    F->>F: Resolve Current Leader PeerAddr
    F->>L: PeerRpc::ForwardFrame (peer_req_id = M, hop = 1, raw_frame)
    L->>L: Verify Leader Fencing (ReadIndex or Lease)
    L->>B: Execute Metadata Mutation / Linearizable Query
    B-->>L: Committed Result
    opt Seal / Register / Flush Broadcast
        L->>EN: RegisterExtent / SealExtentNodePrepare / ForwardFlushed
        EN-->>L: ACK
    end
    L-->>F: PeerRpcResp::ForwardFrameResp (raw_resp_frame, request_id = N)
    F-->>C: TCP Frame Response (request_id = N)
```

- **Internal Peer Server & `RaftNetworkV2` (`components/stream-manager/src/peer/`):**
  - Listens on `raft_port` (`9802` default) with length-delimited FlatBuffers-framed `PeerRpc` messages multiplexed by `peer_req_id: u64`.
  - Serves `PeerRpc::ForwardFrame { hop_count: u8, raw_frame: Bytes } -> Result<Bytes, LeaderHint>` in **both** `mysql` and `raft` modes. Because `PeerRpc` carries its own `peer_req_id: u64`, multiple clients reusing `request_id = 1` on a Follower SM never collide, and the response `Frame` preserves the caller's exact `request_id`.
  - Implements `RaftNetworkFactory` + `RaftNetworkV2` (`append_entries`, `vote`, `pre_vote`, `transfer_leader`, and chunked `full_snapshot` streaming into unique staged temp files verified before `raft.install_full_snapshot`), using separate pooled connections for `new_heartbeat_client()` and `new_snapshot_client()` so snapshot transfers never head-of-line block Raft heartbeats.
  - **Deterministic cluster bootstrap:** On first boot (`!raft.is_initialized()`), a single-node config initializes immediately; in a multi-node static `raft_peers` config, the lowest `node_id` initializes membership once peers are reachable (matching Kubernetes `StatefulSet` `sm-0` startup order).
- **Unified `SmRequestRouter` & Leadership Lifecycle ([`components/stream-manager/src/lib.rs`](../../components/stream-manager/src/lib.rs), [`heartbeat_checker.rs`](../../components/stream-manager/src/heartbeat_checker.rs), [`allocator.rs`](../../components/stream-manager/src/allocator.rs)):**
  - **On Leader SM:** Dispatches frames locally to `StreamManagerStore`. In `raft` mode, client discovery (`DescribeStream`, `DescribeExtent`, `Seek`, `SeekTimestamp`) and `/cluster/drain-safe` execute `raft.ensure_linearizable(ReadPolicy::ReadIndex)` before reading RocksDB; `try_acquire_leadership` and `renew_leadership` also call `ensure_linearizable(ReadPolicy::ReadIndex)` so a partitioned former leader aborts in-flight failover batches immediately (`ISSUE4-004`).
  - **On Follower SM:** Resolves the Leader's `peer_addr` (via Raft `metrics()` in `raft` mode, or short-TTL cached `stream_manager_leadership` lookup / lease acquisition if vacant in `mysql` mode), waits up to `min(request_timeout_ms, 1500ms)` during active leader elections, and forwards via `PeerRpc::ForwardFrame` with one retry (`hop_count <= 2`) on mid-flight `LeaderHint`.
  - Direct follower `MetadataStore` calls in tests and HTTP `/cluster/drain-safe` probes on follower SMs also route linearizably through the Leader.
  - **Leader-local simplifications:** Simplify `SuspectRegistry` to a plain local `Mutex<HashMap<String, Instant>>` cleared directly on `Connect`/`Heartbeat` and reset alongside `stale_flush_tracker` on `follower -> leader` transitions; trigger `reconcile_on_startup()` asynchronously upon becoming Leader instead of blocking `StreamManager::start()`.
  - **Graceful stop:** `StreamManager::stop()` transfers Raft leadership (`transfer_leader`) in `raft` mode or releases `stream_manager_leadership` in `mysql` mode for near-zero-downtime rolling restarts.
  - **Observability:** Add `sm_raft_term`, `sm_raft_last_applied_index`, `sm_forwarded_requests_total`, and `sm_metadata_errors_total` to [`components/stream-manager/src/metrics.rs`](../../components/stream-manager/src/metrics.rs).

---

## 5. Implementation Steps

1. **Dependencies & Config (`config-and-deps`):**
   - Add `openraft`, `openraft-rt-tokio`, and `rocksdb` to workspace `Cargo.toml` and `components/stream-manager/Cargo.toml` (reusing workspace `flatbuffers` and `serde_json`).
   - Extend `StreamManagerConfig` in [`components/common/src/config.rs`](../../components/common/src/config.rs) and [`conf/stream-manager.toml`](../../conf/stream-manager.toml) with `metadata_backend` and `raft_*` fields.
2. **Multiplexed Server & Single-Session EN Client (`multiplexed-server-and-en-client`):**
   - Add `.multiplexed(true)` concurrent connection serving in [`components/server/src/handler.rs`](../../components/server/src/handler.rs).
   - Refactor [`components/extent-node/src/stream_manager_client.rs`](../../components/extent-node/src/stream_manager_client.rs) onto a single shared `Arc<StreamClient>` session for `Connect`, `Heartbeat`, `UpdateExtentImmutable`, `UpdateExtentFlushed`, `UpdateExtentProgressBatch`, `IsolateNode`, `HealReplica`, and `Disconnect`.
3. **Metadata Facade & MySQL Refactor (`metadata-abstraction`):**
   - Extract `metadata/types.rs`, move SQL modules into `metadata/mysql/` (`MySqlMetadataBackend`), add `peer_addr` to `stream_manager_leadership` in `V1__initial_schema.sql`, and expose the enum-dispatched `MetadataStore` facade + `StreamManager::metadata_store()`.
4. **OpenRaft + RocksDB Storage (`raft-rocksdb-storage`):**
   - Implement `metadata/raft/{types,schema,log_store,state_machine}.rs` covering `raft_metadata`, `sm_metadata`, all domain/secondary-index CFs, batched `WriteBatch` `apply()`, deterministic `StampedCommand` execution, `seek_timestamp_with_hook` snapshot isolation, and streaming zstd + CRC32 snapshots.
5. **Internal Peer Transport & `SmRequestRouter` (`peer-network-and-router`):**
   - Implement `peer/` TCP server & pooled client on `raft_port` (`ForwardFrame` + `RaftNetworkV2` with dedicated heartbeat/snapshot sockets + deterministic bootstrap) and wire `SmRequestRouter` in `StreamManager::start`.
6. **Leadership Lifecycle, `SuspectRegistry` Simplification & Metrics (`leadership-and-simplifications`):**
   - Integrate single-leader transitions with `heartbeat_checker` and async leader-entry `reconcile_on_startup`, simplify `SuspectRegistry`, add graceful Raft leadership transfer on shutdown, and expose Prometheus/OTLP metrics.
7. **Verification (`tests-and-verification`):**
   - Run `openraft::testing::log::Suite::test_all` and `openraft::testing::ApplicationSuite` against `RocksLogStore` and `RocksStateMachine`.
   - Update [`components/extent-node/src/store/tests/shutdown_and_failover.rs`](../../components/extent-node/src/store/tests/shutdown_and_failover.rs) to assert single-socket multiplexing (`active_tcp_connections == 1`) with `< 50ms` lifecycle p99 latency under concurrent `UpdateExtentProgressBatch` load.
   - Run parameterized backend conformance tests across both `MySqlMetadataBackend` and `RaftMetadataBackend`.
   - Add `tests/raft_multi_sm_failover.rs` testing a 3-node Raft SM cluster + 3 ENs (zero MySQL) with clients and ENs pinned to Follower SMs, Leader kill/failover, RocksDB restart durability, and snapshot catch-up, plus full regression runs on existing MySQL integration suites.
