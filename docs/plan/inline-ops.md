# Plan: Per-Stream Single-Writer Admin Pipeline & Atomic `StreamRoleState`

## Motivation

Today `extent-node` coordinates stream mutations through two overlapping concurrency mechanisms:

1. **Per-stream leader election (`stream.in_flight` + `job_tx`/`job_rx`)** for data appends (`Append`, `AppendBatch`, `FLAG_SYSTEM_TICK`).
2. **Node-wide `role_transition: ShardedRwLock` + `while in_flight > 0 { yield_now().await }` spin-drain** (`store/seal.rs:148-160`) for control ops (`SealExtentNodePrepare`, `SealExtentNodeCommit`, `RegisterExtent`, `fence_stale_epoch`, `DeleteStream`).

Role transitions are conceptually **per-stream**, not node-wide. `role_transition` ended up node-wide historically because per-stream state was split across three separate store-level maps (`self.streams`, `self.replicas`, `self.sealed_epochs`) and because `ExtentNode::stop()` piggybacked its `rejecting_seal_prepare` gate onto `role_transition.write()`.

Unifying per-stream role/epoch/fence state onto `Stream` and routing per-stream admin ops through the existing RocksDB-style single-writer `in_flight` pipeline yields:

- **Zero node-wide locks** and **zero secondary `replicas.pin()` lookups** on all hot paths (`handle_append`, `handle_append_batch_inner`, `drain_follower_jobs`, `handle_read`, `handle_forward*`, watermark reader).
- **Structural mutual exclusion** between appends and `Seal`/`Fence`/`RegisterExtent`/`DeleteStream` on a stream — removing the `yield_now().await` drain loop and eliminating the `HPC-001` class of fence/admission races by construction.
- **Per-stream isolation**: sealing or re-registering stream A never stalls stream B.

## Target Architecture

```mermaid
flowchart TD
    subgraph HotDataPlane [Hot Data Plane - Zero Node Locks]
        Append["handle_append / handle_append_batch_inner"]
        Read["handle_read / QueryOffset / LookupTimestamp"]
        Forward["handle_forward* (Secondary)"]
    end

    subgraph ControlPlane [Control Plane]
        SealPrep["SealExtentNodePrepare"]
        SealCommit["SealExtentNodeCommit"]
        RegExt["RegisterExtent"]
        Fence["fence_stale_epoch / DeleteStream"]
    end

    subgraph StreamUnit [Per-Stream State - Arc Stream]
        RoleState["role_state: ArcSwap StreamRoleState (epoch, sealed_epoch, replica)"]
        InFlight["in_flight: AtomicU64 Leader Election"]
        AdminQ["admin_tx / admin_rx (Priority Admin Ops)"]
        DataQ["job_tx / job_rx (AppendJob)"]
        Locks["writers: Mutex -> inner: RwLock"]
    end

    ControlLock["Store::control_lock: Mutex (stream creation/removal + shutdown gate only)"]

    Append -->|"1. load role_state"| RoleState
    Append -->|"2. fetch_add(in_flight)"| InFlight
    InFlight -->|"prev == 0 (leader): re-check role_state, write, drain"| Locks
    InFlight -->|"prev > 0 (follower)"| DataQ

    SealPrep -->|"fence + shutdown gate"| ControlLock
    SealCommit -->|"fence"| ControlLock
    RegExt -->|"create absent stream"| ControlLock
    Fence -->|"fence / remove"| ControlLock

    SealPrep -->|"existing stream: submit_admin_op"| InFlight
    SealCommit -->|"existing stream: submit_admin_op"| InFlight
    RegExt -->|"existing stream: submit_admin_op"| InFlight
    Fence -->|"existing stream: submit_admin_op"| InFlight
    InFlight -->|"admin follower"| AdminQ
    AdminQ -->|"drained BEFORE job_rx by leader"| Locks

    Read -->|"inner.read() + load role_state"| Locks
    Forward -->|"writers.lock() + load role_state"| Locks
```

## Key Invariants

- **Single source of truth per stream (`StreamRoleState`):** `epoch`, `sealed_epoch`, and `Option<Arc<ReplicaInfo>>` live together in `Stream::role_state: ArcSwap<StreamRoleState>` (using workspace `arc-swap`). `ExtentNodeStore::replicas` is removed; `get_replica_info(stream_id)` reads `streams[stream_id].role_state()`.
- **Strict lock & publication order:**
  - `writers.lock()` -> `inner.write()` -> `role_state.store(...)` for every role/epoch/extent mutation.
  - `handle_read` loads `role_state` **inside** `Stream::snapshot_for_read` (`inner.read()`), guaranteeing atomic consistency between `(epoch, replica, sealed_epoch)` and `(local_max, extents, is_quorum_sealed, is_immutable)` with zero `role_transition` lock.
  - Secondary `handle_forward*` checks `role_state` **inside** `stream.writers.lock()`, serializing strictly against `SealPrepare`, `SealCommit`, `RegisterExtent`, and `ForwardInitExtent`.
- **Priority admin execution without backlog stall:** Fencing ops (`SealPrepare`, `SealCommit`, `FenceStaleEpoch`, `DeleteStream`) atomically raise `sealed_epoch` on `Stream` immediately before entering `in_flight`. When the leader drains, it drains `admin_rx` **before** `job_rx` (decrementing `in_flight` by `admin_count + data_count`), so queued appends immediately fail fast with `ErrorCode::EpochSealed` without waiting behind a backlog.
- **No lost `oneshot` replies on `DeleteStream`:** `ExtentNodeStore::streams` stores `Arc<Stream>`. `DeleteStream` removes the entry from `self.streams` under `control_lock` first, then submits `StreamOps::Delete` directly on that `Arc<Stream>` so any in-flight leader finishes draining all queued ops (never losing its `Stream` reference) and releases arena memory before `DeleteStreamResp` returns.
- **Zero-race leader handoff proof:** On `handle_append` / `handle_append_batch_inner`, after `in_flight.fetch_add(n, Acquire)` returns `prev == 0`, the leader re-checks `stream.is_epoch_sealed(epoch) || stream.epoch() != epoch`. Because every admin op either runs via `in_flight` (`Release` on exit) or executes while holding `in_flight`, the `Acquire`/`Release` edge guarantees an append can never slip past a completed `SealPrepare` / `FenceStaleEpoch`.

## Implementation Steps

### Step 1: Add `StreamRoleState` (`ArcSwap`) and `Arc<Stream>` in `ExtentNodeStore`
- Add `arc-swap = { workspace = true }` to `components/extent-node/Cargo.toml`.
- Define `StreamRoleState` (`epoch`, `sealed_epoch`, `replica: Option<Arc<ReplicaInfo>>`) and helper methods (`is_epoch_sealed`, `primary_replica_at`, `secondary_replica_at`) in `components/extent-node/src/stream.rs`.
- Add `role_state: ArcSwap<StreamRoleState>` and atomic `update_role_state` / `fence_epoch_immediate` helpers on `Stream` in `components/extent-node/src/stream/metadata_and_producer.rs` and `components/extent-node/src/stream/lifecycle_and_seal.rs`.
- Change `ExtentNodeStore::streams` to `papaya::HashMap<StreamId, Arc<Stream>, IdentityBuildHasher>` and remove `ExtentNodeStore::replicas` in `components/extent-node/src/store/mod.rs`; route `get_replica_info`, `primary_replica_at`, `secondary_index`, sweepers, and `downstream.rs` watermark checks through `stream.role_state()`.

### Step 2: Add Per-Stream `StreamOps` Queue & Priority Drain
- Define `StreamOps` (`SealPrepare`, `SealCommit`, `RegisterExtent`, `FenceStaleEpoch`, `Delete`) with `tokio::sync::oneshot::Sender` replies in `components/extent-node/src/store/types.rs` and add `admin_tx` / `admin_rx` channels to `Stream` in `components/extent-node/src/stream.rs`.
- Implement `ExtentNodeStore::submit_stream_op(&self, stream: &Arc<Stream>, op: StreamOps)` using `stream.in_flight()` leader election:
  - `prev == 0`: execute `op` inline, decrement `in_flight`, and if `remaining > 1`, invoke `drain_follower_jobs(&stream).await`.
  - `prev > 0`: push `op` onto `stream.admin_tx()` and `.await` the `oneshot::Receiver`.
- Update `drain_follower_jobs(&self, stream: &Arc<Stream>)` in `components/extent-node/src/store/append/drain_and_seal.rs` to:
  - Take `&Arc<Stream>` directly (eliminating repeated `self.streams.pin()` lookups).
  - Drain `stream.admin_rx()` **before** `stream.job_rx()` on every loop iteration, execute all drained admin ops first, then process drained `AppendJob`s, and `fetch_sub((admin_len + data_len) as u64, Ordering::Release)`.
  - Validate `role_state` inside `writers.lock()` -> `inner.write()` for `try_resume_deferred_successor_on_stream` so off-leader callers (`ForwardFlushed`, S3 flusher) remain race-free.

### Step 3: Migrate Control Ops onto `StreamOps` + Cold `control_lock`
- Replace `role_transition: ShardedRwLock` with `control_lock: parking_lot::Mutex<()>` in `components/extent-node/src/store/mod.rs` and delete `ShardedRwLock` from `components/extent-node/src/store/types.rs`.
- Refactor `components/extent-node/src/store/seal.rs`:
  - `handle_seal`: check `rejecting_seal_prepare`, bump `active_seal_prepares`, record `sealed_epochs`, and grab `Option<Arc<Stream>>` under `control_lock`; drop `control_lock`; if `Some(stream)`, immediately fence `stream` and run `StreamOps::SealPrepare` via `submit_stream_op` (deleting the `while inflight > 0 { yield_now().await }` loop).
  - `handle_seal_commit` (`async fn`): record `sealed_epochs` under `control_lock`, then submit `StreamOps::SealCommit` for existing streams.
  - `handle_delete_stream`: delete S3 objects first (`KB2-003`), then under `control_lock` insert `u64::MAX` into `sealed_epochs` and remove `Arc<Stream>` from `self.streams`, then run `StreamOps::Delete` on the removed `Arc<Stream>` to drain writers and drop arenas off-lock.
- Refactor `components/extent-node/src/store/register.rs`:
  - `handle_register_extent` (`async fn`): under `control_lock`, reject if `sealed_epochs` fences `epoch`; if absent, create & insert `Arc<Stream>` with initial `StreamRoleState`; if present, drop `control_lock` and run `StreamOps::RegisterExtent` via `submit_stream_op`.
- Refactor `fence_stale_epoch` in `components/extent-node/src/store/mod.rs` (and its async call sites in `components/extent-node/src/lib.rs` and tests) to fence under `control_lock` + submit `StreamOps::FenceStaleEpoch`.
- Update `components/extent-node/src/store/shutdown.rs` to guard `reject_new_seal_prepares` with `control_lock` and read `stream.role_state()` in shutdown helpers.

### Step 4: Remove All `role_transition` Locks from Hot Data Paths
- **Append path** (`store/append.rs`, `store/append/append_batch_inner.rs`, `store/append/raw_batch.rs`, `store/append/split_batch.rs`):
  - Remove `role_transition.read()`.
  - Load `stream.role_state()` for pre-validation, run `in_flight.fetch_add`, and on `prev == 0` re-verify `epoch` and `!is_epoch_sealed(epoch)` from `stream.role_state()` before mutating the extent.
- **Read path** (`store/read.rs`, `stream/inspection.rs`):
  - Remove `role_transition.read()` and `replicas.pin()`.
  - Extend `Stream::snapshot_for_read` to return `role_state: Arc<StreamRoleState>` alongside `(local_max, cur_epoch_start, extent, ext_quorum_sealed, ext_sealed, evicted)` under its single short `inner.read()` lock.
- **Secondary forward path** (`store/forward.rs`, `stream/io.rs`):
  - Remove `role_transition.read()` / `write()`.
  - Check `stream.role_state()` (`!is_epoch_sealed(epoch) && secondary_replica_at(epoch)`) inside `stream.writers.lock()` for `handle_forward`, `handle_forward_batch`, `handle_forward_batch_frame`, and `handle_forward_checksum`; serialize `handle_forward_init_extent` under `stream.writers.lock()` -> `stream.inner.write()` updating `role_state` atomically.
- **Watermark reader & sweepers** (`downstream.rs`, `store/mod.rs`):
  - Remove `role_transition.read()` and read `stream.role_state()` directly.

### Step 5: Concurrency Stress Tests & Benchmark Verification
- Add targeted concurrency tests in `components/extent-node/src/store/tests/replication_and_concurrency.rs`:
  - Hammer `handle_append` concurrently with `SealExtentNodePrepare` + `SealExtentNodeCommit` + `RegisterExtent(E+1)` across multiple threads, verifying zero lost ACKs, zero appends admitted past `SealExtentNodeResp.end_offset`, and zero `oneshot` hangs.
  - Concurrent `handle_append` + `handle_delete_stream` verifying clean drain and `ArenaBudget` reclamation.
  - Concurrent `handle_forward_batch_frame` + `SealExtentNodePrepare` on a Secondary verifying strict exclusion.
- Verification commands:
  1. `cargo fmt --all -- --check`
  2. `cargo clippy --workspace --all-targets -- -D warnings`
  3. `cargo test --workspace --lib`
  4. `CARGO_TARGET_DIR=/data/repo/lake-stream/target cargo bench --package extent-node --bench store_append` against `after_fixes` and `before_opt_hot_path` baselines.
